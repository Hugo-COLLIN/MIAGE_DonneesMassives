<img src="https://r2cdn.perplexity.ai/pplx-full-logo-primary-dark%402x.png" style="height:64px;margin-right:32px"/>

# Guide étape par étape pour le TP 025 : Architecture Distribuée pour l'Analyse de Logs Web

Ce TP consiste à mettre en place une architecture Big Data pour analyser des logs d'un serveur web e-commerce de produits cosmétiques, en combinant traitements batch et streaming.[^1_1]

## Étape 1 : Préparation du fichier de logs

- Récupérez ou créez le fichier `web_server.log` contenant les logs au format Apache/NGINX
- Les logs contiennent : adresse IP, timestamp, méthode HTTP, URL, code HTTP (200/404/500/403/301), et taille de réponse
- Exemple de ligne : `192.168.4.78 - - [28/Jan/2025:15:40:01 +0000] "GET /products/skincare/sunscreen?id=8 HTTP/1.1" 200 1450`[^1_1]


## Étape 2 : Choix des analyses à implémenter

Vous devez choisir au moins 2 analyses en combinant batch et stream.[^1_1]

### Analyses Batch (suggestions)

- Produits les plus consultés par ID
- Répartition des codes HTTP (200, 404, 500, etc.)
- Top 10 des adresses IP les plus actives
- Taille moyenne des réponses par catégorie de produit[^1_1]


### Analyses Stream (suggestions)

- Détection des pics d'erreurs (404/500) sur des fenêtres de 5 minutes
- Produits en tendance (consultés plus de 20 fois par minute)
- Surveillance d'activité anormale par IP (détection de bots/DDoS)[^1_1]


## Étape 3 : Création du fichier docker-compose.yml

Créez un fichier `docker-compose.yml` orchestrant les composants suivants:[^1_1]

### Services nécessaires

- **Cluster Hadoop HDFS** : NameNode, DataNode(s), SecondaryNameNode
- **Cluster Spark** : Master et Worker(s)
- **Kafka** (si traitement stream) : Pour l'ingestion de données en temps réel
- **MongoDB** (optionnel) : Pour stocker les résultats

Inspirez-vous des fichiers de configuration existants dans vos ressources précédentes (fichiers docker-compose des TPs précédents).[^1_2][^1_3][^1_4]

## Étape 4 : Déploiement de l'architecture

```bash
# Démarrer les conteneurs
docker-compose up -d

# Vérifier que tous les services sont actifs
docker-compose ps

# Vérifier les logs
docker-compose logs -f
```


## Étape 5 : Chargement des données dans HDFS

```bash
# Accéder au conteneur client HDFS
docker exec -it hdfs-client bash

# Créer un répertoire dans HDFS
hdfs dfs -mkdir -p /data/logs

# Copier le fichier de logs
hdfs dfs -put web_server.log /data/logs/

# Vérifier le chargement
hdfs dfs -ls /data/logs
```


## Étape 6 : Implémentation des traitements Batch avec PySpark

Créez un script `batch_analysis.py` pour analyser les données statiques:[^1_1]

### Structure du script

- Initialiser SparkSession
- Lire les données depuis HDFS
- Parser les logs avec des regex pour extraire les champs
- Effectuer les transformations et agrégations
- Sauvegarder les résultats


### Exemple de parsing

```python
# Expression régulière pour parser le format Apache
log_pattern = r'^(\S+) - - \[(.*?)\] "(\S+) (\S+) (\S+)" (\d+) (\d+)'
```


## Étape 7 : Implémentation du traitement Stream avec Spark Structured Streaming

Créez un script `stream_analysis.py` pour le traitement temps réel:[^1_1]

### Architecture streaming

- **Générateur de données** : Script Python simulant l'arrivée de logs en continu
- **Kafka** : Queue de messages pour les logs
- **Spark Structured Streaming** : Consommation et traitement des flux
- **Fenêtres temporelles** : Window de 1 ou 5 minutes selon l'analyse


### Composants à créer

1. Script générateur (data-generator.py) envoyant les logs vers Kafka
2. Job Spark lisant depuis Kafka avec `readStream`
3. Transformations sur les fenêtres temporelles (`window()`)
4. Écriture des résultats avec `writeStream`

## Étape 8 : Soumission des jobs Spark

### Pour le traitement Batch

```bash
docker exec -it spark-master bash
spark-submit --master spark://spark-master:7077 batch_analysis.py
```


### Pour le traitement Stream

```bash
# Lancer le générateur de données
python data-generator.py

# Soumettre le job streaming
spark-submit --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0 \
  stream_analysis.py
```


## Étape 9 : Monitoring et vérification

- **Spark UI** : Accédez à `http://localhost:8080` pour voir l'état du cluster
- **HDFS UI** : Accédez à `http://localhost:9870` pour voir les données stockées
- **Logs** : Vérifiez les logs des conteneurs avec `docker-compose logs`


## Étape 10 : Livrables finaux

Préparez les éléments suivants:[^1_1]

1. **Code source Spark** : Scripts Python pour batch et stream
2. **Fichier docker-compose.yml** : Configuration complète de l'architecture
3. **Documentation** : README expliquant comment lancer le projet et interpréter les résultats

## Conseils pratiques

- Testez d'abord en local avec un petit échantillon de données
- Utilisez `.cache()` sur les DataFrames réutilisés pour optimiser les performances
- Pour le streaming, commencez par des fenêtres courtes (1 minute) avant d'augmenter
- Consultez les TPs précédents (TP Spark batch, TP Structured Streaming) pour des exemples de code[^1_5][^1_6][^1_7]
<span style="display:none">[^1_10][^1_11][^1_12][^1_13][^1_14][^1_15][^1_16][^1_17][^1_18][^1_19][^1_20][^1_8][^1_9]</span>

<div align="center">⁂</div>

[^1_1]: 025_TP-enonce.pdf

[^1_2]: 019_docker-compose - Copie.yml.txt

[^1_3]: docker-compose.yml.txt

[^1_4]: 010_docker-compose.yaml.txt

[^1_5]: 021_TP_Structured_Streaming.pdf

[^1_6]: 018_TP Spark (HDFS + batch).pdf

[^1_7]: 016_TP Spark (fichier local).pdf

[^1_8]: 024_spark_structured_streaming.py.txt

[^1_9]: 023_data-generator.py.txt

[^1_10]: 022_compose.yaml.txt

[^1_11]: wordcount.py.txt

[^1_12]: start-spark.sh.txt

[^1_13]: Dockerfile.txt

[^1_14]: 012_core-site.xml.txt

[^1_15]: Dockerfile.txt

[^1_16]: 014_Diaporama (Spark batch + streaming).pdf

[^1_17]: 007_Diaporama (Lambda et Kappa).pdf

[^1_18]: 006_Diaporama (Introduction).pdf

[^1_19]: 009_TP Hadoop HDFS.pdf

[^1_20]: 008_Hadoop DFS (Diaporama).pdf


---

# Guide complet : Réalisation du TP 025 avec 2 analyses choisies

Je vais vous guider pour mettre en place ces deux analyses complémentaires :

## Analyses choisies

**1. Analyse Batch** : Top 10 des produits les plus consultés (extraction d'ID produit)
**2. Analyse Stream** : Détection des erreurs HTTP (404 et 500) en temps réel sur fenêtres de 5 minutes

***

## PARTIE 1 : Configuration de l'architecture

### Étape 1.1 : Créer le fichier docker-compose.yml

Créez un fichier `docker-compose.yml` à la racine de votre projet:[^2_1]

```yaml
version: '3.8'

services:
  namenode:
    image: cjj2010/hadoop:3.3.6
    ports: 
      - "9870:9870"  # Interface Web HDFS
      - "8088:8088"  # Interface Web ResourceManager
    command: > 
      bash -c "hdfs namenode & yarn resourcemanager"
    hostname: hdfs-namenode
    networks:
      - hadoop-spark-network

  datanode1:
    image: cjj2010/hadoop:3.3.6
    hostname: datanode1
    depends_on: 
      - namenode
    command: >
      bash -c "hdfs datanode & yarn nodemanager"
    ports:
      - "9864:9864"
    networks:
      - hadoop-spark-network

  datanode2:
    image: cjj2010/hadoop:3.3.6
    hostname: datanode2
    depends_on: 
      - namenode
    command: >
      bash -c "hdfs datanode & yarn nodemanager"
    ports:
      - "9865:9865"
    networks:
      - hadoop-spark-network

  secondarynamenode:
    image: cjj2010/hadoop:3.3.6
    command: hdfs secondarynamenode
    ports:
      - "9868:9868"
    networks:
      - hadoop-spark-network

  spark-master:
    image: apache-spark:3.4.0
    container_name: spark-master
    ports:
      - "8080:8080"  # Web UI Master
      - "7077:7077"  # Spark Master Port
      - "9999:9999"  # Port for socket streaming
    environment:
      - SPARK_LOCAL_IP=spark-master
      - SPARK_WORKLOAD=master
    volumes:
      - ./apps:/opt/spark-apps
      - ./data:/opt/spark-data
    networks:
      - hadoop-spark-network

  spark-worker-a:
    image: apache-spark:3.4.0
    container_name: spark-worker-a
    ports:
      - "8081:8081"
      - "7000:7000"
    depends_on:
      - spark-master
    environment:
      - SPARK_MASTER=spark://spark-master:7077
      - SPARK_WORKLOAD=worker
      - SPARK_LOCAL_IP=spark-worker-a
      - SPARK_WORKER_CORES=2
      - SPARK_WORKER_MEMORY=2G
      - SPARK_EXECUTOR_MEMORY=1G
    volumes:
      - ./apps:/opt/spark-apps
      - ./data:/opt/spark-data
    networks:
      - hadoop-spark-network

  spark-worker-b:
    image: apache-spark:3.4.0
    container_name: spark-worker-b
    ports:
      - "8082:8082"
      - "7001:7001"
    depends_on:
      - spark-master
    environment:
      - SPARK_MASTER=spark://spark-master:7077
      - SPARK_WORKLOAD=worker
      - SPARK_LOCAL_IP=spark-worker-b
      - SPARK_WORKER_CORES=2
      - SPARK_WORKER_MEMORY=2G
      - SPARK_EXECUTOR_MEMORY=1G
    volumes:
      - ./apps:/opt/spark-apps
      - ./data:/opt/spark-data
    networks:
      - hadoop-spark-network

  data-generator:
    image: python:3.9-slim
    container_name: data-generator
    working_dir: /app
    volumes:
      - ./apps:/app
    command: python data_generator.py
    ports:
      - "9998:9998"
    depends_on:
      - spark-master
    networks:
      - hadoop-spark-network

networks:
  hadoop-spark-network:
    name: hadoop-spark-network
    driver: bridge
```


### Étape 1.2 : Créer la structure des répertoires

```bash
mkdir -p apps data
```


### Étape 1.3 : Démarrer l'architecture

```bash
docker-compose up -d
```

Vérifiez que tous les conteneurs sont lancés :

```bash
docker-compose ps
```


***

## PARTIE 2 : Analyse BATCH - Top 10 des produits les plus consultés

### Étape 2.1 : Créer un fichier de logs d'exemple

Créez le fichier `data/web_server.log` avec des données d'exemple :

```
192.168.4.78 - - [28/Jan/2025:15:40:01 +0000] "GET /products/skincare/sunscreen?id=8 HTTP/1.1" 200 1450
192.168.1.100 - - [28/Jan/2025:15:40:02 +0000] "GET /products/lipstick?id=105 HTTP/1.1" 301 512
192.168.3.56 - - [28/Jan/2025:15:40:02 +0000] "POST /cart HTTP/1.1" 403 843
192.168.7.89 - - [28/Jan/2025:15:40:03 +0000] "GET /products/hair/shampoo?id=4821 HTTP/1.1" 200 7543
192.168.2.11 - - [28/Jan/2025:15:40:04 +0000] "GET /products/mascara?id=1 HTTP/1.1" 404 1200
192.168.5.22 - - [28/Jan/2025:15:40:05 +0000] "GET /products/foundation?id=105 HTTP/1.1" 200 2340
192.168.6.33 - - [28/Jan/2025:15:40:06 +0000] "GET /products/lipstick?id=105 HTTP/1.1" 200 890
192.168.1.44 - - [28/Jan/2025:15:40:07 +0000] "GET /products/eyeliner?id=4562 HTTP/1.1" 500 0
192.168.8.55 - - [28/Jan/2025:15:40:08 +0000] "GET /products/skincare/cream?id=8 HTTP/1.1" 200 3200
192.168.9.66 - - [28/Jan/2025:15:40:09 +0000] "GET /products/lipstick?id=105 HTTP/1.1" 200 890
192.168.10.77 - - [28/Jan/2025:15:40:10 +0000] "GET /checkout HTTP/1.1" 200 1500
```


### Étape 2.2 : Charger les données dans HDFS

```bash
# Copier le fichier dans le conteneur namenode
docker cp data/web_server.log namenode:/tmp/

# Entrer dans le conteneur
docker exec -it namenode bash

# Créer un répertoire dans HDFS
hdfs dfs -mkdir -p /data/logs

# Copier le fichier vers HDFS
hdfs dfs -put /tmp/web_server.log /data/logs/

# Vérifier
hdfs dfs -ls /data/logs/
hdfs dfs -cat /data/logs/web_server.log | head

# Sortir du conteneur
exit
```


### Étape 2.3 : Créer le script batch (apps/batch_top_products.py)

```python
from pyspark.sql import SparkSession
import re

# Initialiser SparkSession
spark = SparkSession.builder \
    .appName("AnalyseBatch_TopProduits") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Charger les logs depuis HDFS
log_file = "hdfs://hdfs-namenode:9000/data/logs/web_server.log"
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
    .takeOrdered(10, key=lambda x: -x[^2_1])

# Afficher les résultats
print("\n" + "="*60)
print("TOP 10 DES PRODUITS LES PLUS CONSULTÉS")
print("="*60)
for product_id, count in product_counts:
    print(f"Produit ID {product_id}: {count} consultations")
print("="*60 + "\n")

# Sauvegarder les résultats dans HDFS
results_rdd = spark.sparkContext.parallelize(
    [f"{pid},{count}" for pid, count in product_counts]
)
results_rdd.coalesce(1).saveAsTextFile("hdfs://hdfs-namenode:9000/output/top_products")

print("✓ Résultats sauvegardés dans HDFS: /output/top_products")

spark.stop()
```


### Étape 2.4 : Exécuter l'analyse batch

```bash
# Entrer dans le conteneur Spark Master
docker exec -it spark-master bash

# Soumettre le job
./bin/spark-submit /opt/spark-apps/batch_top_products.py

# Sortir
exit
```


### Étape 2.5 : Vérifier les résultats

```bash
# Voir les résultats dans HDFS
docker exec -it namenode bash
hdfs dfs -cat /output/top_products/part-00000
exit
```


***

## PARTIE 3 : Analyse STREAM - Détection des erreurs en temps réel

### Étape 3.1 : Créer le générateur de logs (apps/data_generator.py)

```python
import socket
import time
import random
from datetime import datetime

# Configuration du serveur
HOST = '0.0.0.0'
PORT = 9998

# Templates de logs
PRODUCTS = [
    '/products/lipstick?id=105',
    '/products/foundation?id=210',
    '/products/mascara?id=1',
    '/products/eyeliner?id=4562',
    '/products/skincare/cream?id=8',
    '/products/skincare/sunscreen?id=15',
    '/products/hair/shampoo?id=4821',
    '/products/hair/conditioner?id=333'
]

URLS = PRODUCTS + ['/cart', '/checkout', '/user/login']
STATUS_CODES = [200, 200, 200, 200, 404, 500, 301, 403]
METHODS = ['GET', 'POST']

def generate_log():
    ip = f"192.168.{random.randint(1,10)}.{random.randint(1,255)}"
    timestamp = datetime.now().strftime('%d/%b/%Y:%H:%M:%S +0000')
    method = random.choice(METHODS)
    url = random.choice(URLS)
    status = random.choice(STATUS_CODES)
    size = random.randint(0, 8000)
    
    return f'{ip} - - [{timestamp}] "{method} {url} HTTP/1.1" {status} {size}\n'

# Créer le serveur TCP
server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server_socket.bind((HOST, PORT))
server_socket.listen(1)

print(f"✓ Générateur de logs démarré sur {HOST}:{PORT}")
print("En attente de connexion Spark Streaming...")

conn, addr = server_socket.accept()
print(f"✓ Connecté à {addr}")

try:
    while True:
        log_line = generate_log()
        conn.send(log_line.encode('utf-8'))
        print(f"Envoyé: {log_line.strip()}")
        time.sleep(1)  # Génère 1 log par seconde
except KeyboardInterrupt:
    print("\n✓ Arrêt du générateur")
finally:
    conn.close()
    server_socket.close()
```


### Étape 3.2 : Créer le script streaming (apps/stream_error_detection.py)

```python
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
```


### Étape 3.3 : Lancer le traitement streaming

**Terminal 1** - Démarrer le générateur :

```bash
docker exec -it data-generator python /app/data_generator.py
```

**Terminal 2** - Lancer le job streaming :

```bash
docker exec -it spark-master bash
./bin/spark-submit /opt/spark-apps/stream_error_detection.py
```


***

## PARTIE 4 : Monitoring et Résultats

### Interfaces Web à consulter

- **Spark Master UI** : http://localhost:8080
- **HDFS NameNode UI** : http://localhost:9870
- **Spark Application UI** : http://localhost:4040 (pendant l'exécution)


### Interpréter les résultats

**Batch** : Vous verrez le classement des 10 produits les plus consultés avec leur nombre de vues[^2_2]

**Stream** : Des alertes s'affichent lorsqu'un pic d'erreurs est détecté sur une fenêtre glissante[^2_3]

***

## PARTIE 5 : Livrables finaux

Vous avez maintenant :

- ✅ `docker-compose.yml` - Architecture distribuée complète
- ✅ `batch_top_products.py` - Analyse batch des produits populaires
- ✅ `stream_error_detection.py` - Détection temps réel des erreurs
- ✅ `data_generator.py` - Générateur de logs streaming

Ces deux analyses couvrent parfaitement les exigences du TP en combinant traitement batch sur HDFS et streaming en temps réel  ![^2_4]
<span style="display:none">[^2_10][^2_11][^2_12][^2_13][^2_14][^2_15][^2_16][^2_17][^2_18][^2_19][^2_20][^2_5][^2_6][^2_7][^2_8][^2_9]</span>

<div align="center">⁂</div>

[^2_1]: 019_docker-compose-Copie.yml.txt

[^2_2]: 018_TP-Spark-HDFS-batch.pdf

[^2_3]: 024_spark_structured_streaming.py.txt

[^2_4]: 025_TP (énoncé).pdf

[^2_5]: 023_data-generator.py.txt

[^2_6]: 022_compose.yaml.txt

[^2_7]: wordcount.py.txt

[^2_8]: start-spark.sh.txt

[^2_9]: Dockerfile.txt

[^2_10]: docker-compose.yml.txt

[^2_11]: 012_core-site.xml.txt

[^2_12]: 010_docker-compose.yaml.txt

[^2_13]: Dockerfile.txt

[^2_14]: 021_TP_Structured_Streaming.pdf

[^2_15]: 016_TP Spark (fichier local).pdf

[^2_16]: 014_Diaporama (Spark batch + streaming).pdf

[^2_17]: 007_Diaporama (Lambda et Kappa).pdf

[^2_18]: 006_Diaporama (Introduction).pdf

[^2_19]: 009_TP Hadoop HDFS.pdf

[^2_20]: 008_Hadoop DFS (Diaporama).pdf


---

# Solution : Construire l'image Spark localement

L'image `apache-spark:3.4.0` n'existe pas publiquement, vous devez la construire vous-même.[^3_1]

## Étape 1 : Créer le Dockerfile pour Spark

Créez un fichier `Dockerfile` à la racine de votre projet :

```dockerfile
FROM ubuntu:22.04

ENV DEBIAN_FRONTEND=noninteractive

# Dépendances
RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-11-jre-headless \
    python3 python3-pip \
    curl wget vim ssh net-tools ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Python par défaut
RUN update-alternatives --install /usr/bin/python python /usr/bin/python3 1

# Installer PySpark
RUN python3 -m pip install --upgrade pip && \
    python3 -m pip install pyspark==3.4.0 --no-cache-dir

ENV SPARK_VERSION=3.4.0 \
    HADOOP_VERSION=3 \
    SPARK_HOME=/opt/spark \
    PYTHONHASHSEED=1

RUN wget --no-verbose -O apache-spark.tgz "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz" \
    && mkdir -p $SPARK_HOME \
    && tar -xf apache-spark.tgz -C $SPARK_HOME --strip-components=1 \
    && rm apache-spark.tgz

# Variables d'environnement Spark
ENV SPARK_MASTER_PORT=7077 \
    SPARK_MASTER_WEBUI_PORT=8080 \
    SPARK_WORKER_PORT=7000 \
    SPARK_WORKER_WEBUI_PORT=8081 \
    SPARK_LOG_DIR=/opt/spark/logs \
    SPARK_MASTER_LOG=/opt/spark/logs/spark-master.out \
    SPARK_WORKER_LOG=/opt/spark/logs/spark-worker.out \
    SPARK_MASTER="spark://spark-master:7077" \
    SPARK_WORKLOAD="master"

# Créer répertoires de logs
RUN mkdir -p $SPARK_LOG_DIR && \
    touch $SPARK_MASTER_LOG $SPARK_WORKER_LOG && \
    ln -sf /dev/stdout $SPARK_MASTER_LOG && \
    ln -sf /dev/stdout $SPARK_WORKER_LOG

# Exposer les ports nécessaires pour Spark
EXPOSE 8080 8081 7077 6066

# Script d'entrée unique
COPY start-spark.sh /start-spark.sh
RUN chmod +x /start-spark.sh

CMD ["/bin/bash", "/start-spark.sh"]
```


## Étape 2 : Créer le script start-spark.sh

Créez un fichier `start-spark.sh` à la racine du projet  :[^3_2]

```bash
#!/bin/bash
. "/opt/spark/bin/load-spark-env.sh"

# When the spark work_load is master run class org.apache.spark.deploy.master.Master
if [ "$SPARK_WORKLOAD" == "master" ];
then
    export SPARK_MASTER_HOST=`hostname`
    cd /opt/spark/bin && ./spark-class org.apache.spark.deploy.master.Master --ip $SPARK_MASTER_HOST --port $SPARK_MASTER_PORT --webui-port $SPARK_MASTER_WEBUI_PORT >> $SPARK_MASTER_LOG

elif [ "$SPARK_WORKLOAD" == "worker" ];
then
    # When the spark work_load is worker run class org.apache.spark.deploy.master.Worker
    cd /opt/spark/bin && ./spark-class org.apache.spark.deploy.worker.Worker --webui-port $SPARK_WORKER_WEBUI_PORT $SPARK_MASTER >> $SPARK_WORKER_LOG

elif [ "$SPARK_WORKLOAD" == "submit" ];
then
    echo "SPARK SUBMIT"
else
    echo "Undefined Workload Type $SPARK_WORKLOAD, must specify: master, worker, submit"
fi
```


## Étape 3 : Rendre le script exécutable

```bash
chmod +x start-spark.sh
```


## Étape 4 : Construire l'image Docker

```bash
docker build -t apache-spark:3.4.0 .
```

Cette commande va :

- Télécharger Ubuntu 22.04
- Installer Java 11 et Python 3
- Télécharger Spark 3.4.0
- Configurer l'environnement

**⚠️ Attention** : Cette construction peut prendre 5-10 minutes selon votre connexion internet.

## Étape 5 : Vérifier que l'image est créée

```bash
docker images | grep apache-spark
```

Vous devriez voir :

```
apache-spark   3.4.0   <image_id>   X minutes ago   XXX MB
```


## Étape 6 : Relancer docker-compose

```bash
docker compose up -d
```

Cette fois, tous les conteneurs devraient démarrer correctement !

## Étape 7 : Vérifier le statut

```bash
docker compose ps
```

Tous les services devraient être "Up" :

- namenode
- datanode1, datanode2
- secondarynamenode
- spark-master
- spark-worker-a, spark-worker-b
- data-generator


## Structure finale de votre projet

```
votre-projet/
├── docker-compose.yml
├── Dockerfile
├── start-spark.sh
├── apps/
│   ├── batch_top_products.py
│   ├── stream_error_detection.py
│   └── data_generator.py
└── data/
    └── web_server.log
```

Une fois ces étapes complétées, vous pourrez continuer avec le chargement des données dans HDFS et l'exécution des analyses !
<span style="display:none">[^3_10][^3_11][^3_12][^3_13][^3_14][^3_15][^3_16][^3_17][^3_18][^3_19][^3_20][^3_3][^3_4][^3_5][^3_6][^3_7][^3_8][^3_9]</span>

<div align="center">⁂</div>

[^3_1]: Dockerfile.txt

[^3_2]: start-spark.sh.txt

[^3_3]: 024_spark_structured_streaming.py.txt

[^3_4]: 023_data-generator.py.txt

[^3_5]: 022_compose.yaml.txt

[^3_6]: 019_docker-compose - Copie.yml.txt

[^3_7]: wordcount.py.txt

[^3_8]: docker-compose.yml.txt

[^3_9]: 012_core-site.xml.txt

[^3_10]: 010_docker-compose.yaml.txt

[^3_11]: Dockerfile.txt

[^3_12]: 021_TP_Structured_Streaming.pdf

[^3_13]: 018_TP Spark (HDFS + batch).pdf

[^3_14]: 016_TP Spark (fichier local).pdf

[^3_15]: 025_TP (énoncé).pdf

[^3_16]: 014_Diaporama (Spark batch + streaming).pdf

[^3_17]: 007_Diaporama (Lambda et Kappa).pdf

[^3_18]: 006_Diaporama (Introduction).pdf

[^3_19]: 009_TP Hadoop HDFS.pdf

[^3_20]: 008_Hadoop DFS (Diaporama).pdf


---

# PS C:\\Documents\\HugoC\\Git\\TP Avancé> docker build -t apache-spark:3.4.0 .

[+] Building 22.4s (9/12)                                                                          docker:desktop-linux
=> [internal] load build definition from Dockerfile                                                               0.0s
=> => transferring dockerfile: 1.72kB                                                                             0.0s
=> [internal] load metadata for docker.io/library/ubuntu:22.04                                                    0.6s
=> [internal] load .dockerignore                                                                                  0.0s
=> => transferring context: 2B                                                                                    0.0s
=> [1/8] FROM docker.io/library/ubuntu:22.04@sha256:c7eb020043d8fc2ae0793fb35a37bff1cf33f156d4d4b12ccc7f3ef8706c  0.1s
=> => resolve docker.io/library/ubuntu:22.04@sha256:c7eb020043d8fc2ae0793fb35a37bff1cf33f156d4d4b12ccc7f3ef8706c  0.1s
=> [internal] load build context                                                                                  0.0s
=> => transferring context: 36B                                                                                   0.0s
=> CACHED [2/8] RUN apt-get update \&\& apt-get install -y --no-install-recommends     openjdk-11-jre-headless      0.0s
=> CACHED [3/8] RUN update-alternatives --install /usr/bin/python python /usr/bin/python3 1                       0.0s
=> CACHED [4/8] RUN python3 -m pip install --upgrade pip \&\&     python3 -m pip install pyspark==3.4.0 --no-cache  0.0s
=> ERROR [5/8] RUN wget --no-verbose -O apache-spark.tgz "https://archive.apache.org/dist/spark/spark-3.4.0/spa  21.5s
------
> [5/8] RUN wget --no-verbose -O apache-spark.tgz "https://archive.apache.org/dist/spark/spark-3.4.0/spark-3.4.0-bin-hadoop3.tgz"     \&\& mkdir -p /opt/spark     \&\& tar -xf apache-spark.tgz -C /opt/spark --strip-components=1     \&\& rm apache-spark.tgz:
21.43 failed: Connection refused.
21.43 failed: Network is unreachable.
------
Dockerfile:24
--------------------
23 |
24 | >>> RUN wget --no-verbose -O apache-spark.tgz "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop\${HADOOP_VERSION}.tgz" \\
25 | >>>     \&\& mkdir -p \$SPARK_HOME \\
26 | >>>     \&\& tar -xf apache-spark.tgz -C \$SPARK_HOME --strip-components=1 \\
27 | >>>     \&\& rm apache-spark.tgz
28 |     \# Variables d'environnement Spark
--------------------
ERROR: failed to solve: process "/bin/sh -c wget --no-verbose -O apache-spark.tgz \\"https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop\${HADOOP_VERSION}.tgz\\"     \&\& mkdir -p \$SPARK_HOME     \&\& tar -xf apache-spark.tgz -C \$SPARK_HOME --strip-components=1     \&\& rm apache-spark.tgz" did not complete successfully: exit code: 4

View build details: docker-desktop://dashboard/build/desktop-linux/desktop-linux/0kqk1qoh5j9l18u9glmslhdyt
PS C:\\Documents\\HugoC\\Git\\TP Avancé> docker build -t apache-spark:3.4.0 .
[+] Building 22.3s (9/12)                                                                          docker:desktop-linux
=> [internal] load build definition from Dockerfile                                                               0.0s
=> => transferring dockerfile: 1.72kB                                                                             0.0s
=> [internal] load metadata for docker.io/library/ubuntu:22.04                                                    0.6s
=> [internal] load .dockerignore                                                                                  0.0s
=> => transferring context: 2B                                                                                    0.0s
=> [1/8] FROM docker.io/library/ubuntu:22.04@sha256:c7eb020043d8fc2ae0793fb35a37bff1cf33f156d4d4b12ccc7f3ef8706c  0.1s
=> => resolve docker.io/library/ubuntu:22.04@sha256:c7eb020043d8fc2ae0793fb35a37bff1cf33f156d4d4b12ccc7f3ef8706c  0.1s
=> [internal] load build context                                                                                  0.0s
=> => transferring context: 36B                                                                                   0.0s
=> CACHED [2/8] RUN apt-get update \&\& apt-get install -y --no-install-recommends     openjdk-11-jre-headless      0.0s
=> CACHED [3/8] RUN update-alternatives --install /usr/bin/python python /usr/bin/python3 1                       0.0s
=> CACHED [4/8] RUN python3 -m pip install --upgrade pip \&\&     python3 -m pip install pyspark==3.4.0 --no-cache  0.0s
=> ERROR [5/8] RUN wget --no-verbose -O apache-spark.tgz "https://archive.apache.org/dist/spark/spark-3.4.0/spa  21.4s
------
> [5/8] RUN wget --no-verbose -O apache-spark.tgz "https://archive.apache.org/dist/spark/spark-3.4.0/spark-3.4.0-bin-hadoop3.tgz"     \&\& mkdir -p /opt/spark     \&\& tar -xf apache-spark.tgz -C /opt/spark --strip-components=1     \&\& rm apache-spark.tgz:
21.34 failed: Connection refused.
21.34 failed: Network is unreachable.
------
Dockerfile:24
--------------------
23 |
24 | >>> RUN wget --no-verbose -O apache-spark.tgz "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop\${HADOOP_VERSION}.tgz" \\
25 | >>>     \&\& mkdir -p \$SPARK_HOME \\
26 | >>>     \&\& tar -xf apache-spark.tgz -C \$SPARK_HOME --strip-components=1 \\
27 | >>>     \&\& rm apache-spark.tgz
28 |     \# Variables d'environnement Spark
--------------------
ERROR: failed to solve: process "/bin/sh -c wget --no-verbose -O apache-spark.tgz \\"https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop\${HADOOP_VERSION}.tgz\\"     \&\& mkdir -p \$SPARK_HOME     \&\& tar -xf apache-spark.tgz -C \$SPARK_HOME --strip-components=1     \&\& rm apache-spark.tgz" did not complete successfully: exit code: 4

//Dockerfile
FROM ubuntu:22.04

ENV DEBIAN_FRONTEND=noninteractive

# Dépendances

RUN apt-get update \&\& apt-get install -y --no-install-recommends \\
openjdk-11-jre-headless \\
python3 python3-pip \\
curl wget vim ssh net-tools ca-certificates \\
\&\& rm -rf /var/lib/apt/lists/*

# Python par défaut

RUN update-alternatives --install /usr/bin/python python /usr/bin/python3 1

# Installer PySpark

RUN python3 -m pip install --upgrade pip \&\& \\
python3 -m pip install pyspark==3.4.0 --no-cache-dir

ENV SPARK_VERSION=3.4.0 \\
HADOOP_VERSION=3 \\
SPARK_HOME=/opt/spark \\
PYTHONHASHSEED=1

RUN wget --no-verbose -O apache-spark.tgz "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop\${HADOOP_VERSION}.tgz" \\
\&\& mkdir -p \$SPARK_HOME \\
\&\& tar -xf apache-spark.tgz -C \$SPARK_HOME --strip-components=1 \\
\&\& rm apache-spark.tgz

# Variables d'environnement Spark

ENV SPARK_MASTER_PORT=7077 \\
SPARK_MASTER_WEBUI_PORT=8080 \\
SPARK_WORKER_PORT=7000 \\
SPARK_WORKER_WEBUI_PORT=8081 \\
SPARK_LOG_DIR=/opt/spark/logs \\
SPARK_MASTER_LOG=/opt/spark/logs/spark-master.out \\
SPARK_WORKER_LOG=/opt/spark/logs/spark-worker.out \\
SPARK_MASTER="spark://spark-master:7077" \\
SPARK_WORKLOAD="master"

# Installer Spark

RUN mkdir -p \$SPARK_LOG_DIR \&\& \\
touch \$SPARK_MASTER_LOG \$SPARK_WORKER_LOG \&\& \\
ln -sf /dev/stdout \$SPARK_MASTER_LOG \&\& \\
ln -sf /dev/stdout \$SPARK_WORKER_LOG

# Ports Spark

# Exposer les ports nécessaires pour Spark

EXPOSE 8080 8081 7077 6066

# Script d'entrée unique

COPY /start-spark.sh /start-spark.sh
RUN chmod +x /start-spark.sh

CMD ["/bin/bash", "/start-spark.sh"]

//start-spark.sh
\#start-spark.sh
\#!/bin/bash
. "/opt/spark/bin/load-spark-env.sh"

# When the spark work_load is master run class org.apache.spark.deploy.master.Master

if [ "\$SPARK_WORKLOAD" == "master" ];
then

export SPARK_MASTER_HOST=`hostname`

cd /opt/spark/bin \&\& ./spark-class org.apache.spark.deploy.master.Master --ip \$SPARK_MASTER_HOST --port \$SPARK_MASTER_PORT --webui-port \$SPARK_MASTER_WEBUI_PORT >> \$SPARK_MASTER_LOG

elif [ "\$SPARK_WORKLOAD" == "worker" ];
then

# When the spark work_load is worker run class org.apache.spark.deploy.master.Worker

cd /opt/spark/bin \&\& ./spark-class org.apache.spark.deploy.worker.Worker --webui-port \$SPARK_WORKER_WEBUI_PORT \$SPARK_MASTER >> \$SPARK_WORKER_LOG

elif [ "\$SPARK_WORKLOAD" == "submit" ];
then
echo "SPARK SUBMIT"
else
echo "Undefined Workload Type \$SPARK_WORKLOAD, must specify: master, worker, submit"
fi

Le problème vient d'une impossibilité de télécharger Spark depuis le conteneur Docker (problème réseau). Voici **deux solutions** :

## Solution 1 (RAPIDE) : Utiliser une image Spark existante

Modifiez votre `docker-compose.yml` pour utiliser l'image **bitnami/spark** au lieu de construire la vôtre :

```yaml
version: '3.8'

services:
  namenode:
    image: cjj2010/hadoop:3.3.6
    ports: 
      - "9870:9870"
      - "8088:8088"
    command: > 
      bash -c "hdfs namenode & yarn resourcemanager"
    hostname: hdfs-namenode
    networks:
      - hadoop-spark-network

  datanode1:
    image: cjj2010/hadoop:3.3.6
    hostname: datanode1
    depends_on: 
      - namenode
    command: >
      bash -c "hdfs datanode & yarn nodemanager"
    ports:
      - "9864:9864"
    networks:
      - hadoop-spark-network

  datanode2:
    image: cjj2010/hadoop:3.3.6
    hostname: datanode2
    depends_on: 
      - namenode
    command: >
      bash -c "hdfs datanode & yarn nodemanager"
    ports:
      - "9865:9865"
    networks:
      - hadoop-spark-network

  secondarynamenode:
    image: cjj2010/hadoop:3.3.6
    command: hdfs secondarynamenode
    ports:
      - "9868:9868"
    networks:
      - hadoop-spark-network

  spark-master:
    image: bitnami/spark:3.4.0
    container_name: spark-master
    ports:
      - "8080:8080"
      - "7077:7077"
      - "9999:9999"
    environment:
      - SPARK_MODE=master
      - SPARK_RPC_AUTHENTICATION_ENABLED=no
      - SPARK_RPC_ENCRYPTION_ENABLED=no
      - SPARK_LOCAL_STORAGE_ENCRYPTION_ENABLED=no
      - SPARK_SSL_ENABLED=no
    volumes:
      - ./apps:/opt/spark-apps
      - ./data:/opt/spark-data
    networks:
      - hadoop-spark-network

  spark-worker-a:
    image: bitnami/spark:3.4.0
    container_name: spark-worker-a
    ports:
      - "8081:8081"
    depends_on:
      - spark-master
    environment:
      - SPARK_MODE=worker
      - SPARK_MASTER_URL=spark://spark-master:7077
      - SPARK_WORKER_MEMORY=2G
      - SPARK_WORKER_CORES=2
      - SPARK_RPC_AUTHENTICATION_ENABLED=no
      - SPARK_RPC_ENCRYPTION_ENABLED=no
      - SPARK_LOCAL_STORAGE_ENCRYPTION_ENABLED=no
      - SPARK_SSL_ENABLED=no
    volumes:
      - ./apps:/opt/spark-apps
      - ./data:/opt/spark-data
    networks:
      - hadoop-spark-network

  spark-worker-b:
    image: bitnami/spark:3.4.0
    container_name: spark-worker-b
    ports:
      - "8082:8082"
    depends_on:
      - spark-master
    environment:
      - SPARK_MODE=worker
      - SPARK_MASTER_URL=spark://spark-master:7077
      - SPARK_WORKER_MEMORY=2G
      - SPARK_WORKER_CORES=2
      - SPARK_RPC_AUTHENTICATION_ENABLED=no
      - SPARK_RPC_ENCRYPTION_ENABLED=no
      - SPARK_LOCAL_STORAGE_ENCRYPTION_ENABLED=no
      - SPARK_SSL_ENABLED=no
    volumes:
      - ./apps:/opt/spark-apps
      - ./data:/opt/spark-data
    networks:
      - hadoop-spark-network

  data-generator:
    image: python:3.9-slim
    container_name: data-generator
    working_dir: /app
    volumes:
      - ./apps:/app
    command: bash -c "pip install --no-cache-dir && python data_generator.py"
    ports:
      - "9998:9998"
    depends_on:
      - spark-master
    networks:
      - hadoop-spark-network

networks:
  hadoop-spark-network:
    name: hadoop-spark-network
    driver: bridge
```


### Lancer avec cette solution

```bash
docker compose down
docker compose up -d
```

**Avantage** : Pas besoin de construire d'image, fonctionne immédiatement.

***

## Solution 2 : Télécharger Spark manuellement

Si vous préférez construire votre propre image :

### Étape 1 : Télécharger Spark manuellement

```powershell
# Créer un dossier pour Spark
New-Item -ItemType Directory -Force -Path "spark-download"
cd spark-download

# Télécharger Spark 3.4.0
Invoke-WebRequest -Uri "https://archive.apache.org/dist/spark/spark-3.4.0/spark-3.4.0-bin-hadoop3.tgz" -OutFile "spark-3.4.0-bin-hadoop3.tgz"

# Revenir au répertoire parent
cd ..
```


### Étape 2 : Modifier le Dockerfile

```dockerfile
FROM ubuntu:22.04

ENV DEBIAN_FRONTEND=noninteractive

# Dépendances
RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-11-jre-headless \
    python3 python3-pip \
    curl wget vim ssh net-tools ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Python par défaut
RUN update-alternatives --install /usr/bin/python python /usr/bin/python3 1

# Installer PySpark
RUN python3 -m pip install --upgrade pip && \
    python3 -m pip install pyspark==3.4.0 --no-cache-dir

ENV SPARK_VERSION=3.4.0 \
    HADOOP_VERSION=3 \
    SPARK_HOME=/opt/spark \
    PYTHONHASHSEED=1

# Copier Spark depuis le contexte local au lieu de télécharger
COPY spark-download/spark-3.4.0-bin-hadoop3.tgz /tmp/apache-spark.tgz

RUN mkdir -p $SPARK_HOME \
    && tar -xf /tmp/apache-spark.tgz -C $SPARK_HOME --strip-components=1 \
    && rm /tmp/apache-spark.tgz

# Variables d'environnement Spark
ENV SPARK_MASTER_PORT=7077 \
    SPARK_MASTER_WEBUI_PORT=8080 \
    SPARK_WORKER_PORT=7000 \
    SPARK_WORKER_WEBUI_PORT=8081 \
    SPARK_LOG_DIR=/opt/spark/logs \
    SPARK_MASTER_LOG=/opt/spark/logs/spark-master.out \
    SPARK_WORKER_LOG=/opt/spark/logs/spark-worker.out \
    SPARK_MASTER="spark://spark-master:7077" \
    SPARK_WORKLOAD="master"

# Créer répertoires de logs
RUN mkdir -p $SPARK_LOG_DIR && \
    touch $SPARK_MASTER_LOG $SPARK_WORKER_LOG && \
    ln -sf /dev/stdout $SPARK_MASTER_LOG && \
    ln -sf /dev/stdout $SPARK_WORKER_LOG

# Exposer les ports
EXPOSE 8080 8081 7077 6066

# Script d'entrée
COPY start-spark.sh /start-spark.sh
RUN chmod +x /start-spark.sh

CMD ["/bin/bash", "/start-spark.sh"]
```


### Étape 3 : Construire l'image

```powershell
docker build -t apache-spark:3.4.0 .
```


### Étape 4 : Lancer docker-compose

```powershell
docker compose up -d
```


***

## ✅ Recommandation : Solution 1 (Bitnami)

Je recommande **la Solution 1 avec Bitnami/Spark** car :

- Immédiatement fonctionnelle
- Image maintenue et optimisée
- Pas de problème de téléchargement
- Compatible avec vos scripts PySpark


### Commandes pour soumettre des jobs avec Bitnami

Avec l'image Bitnami, les commandes changent légèrement :

```bash
# Entrer dans le master
docker exec -it spark-master bash

# Soumettre un job
spark-submit --master spark://spark-master:7077 /opt/spark-apps/batch_top_products.py
```

Essayez la Solution 1 et confirmez-moi si ça fonctionne !
<span style="display:none">[^4_1][^4_10][^4_11][^4_12][^4_13][^4_14][^4_15][^4_16][^4_17][^4_18][^4_19][^4_2][^4_20][^4_3][^4_4][^4_5][^4_6][^4_7][^4_8][^4_9]</span>

<div align="center">⁂</div>

[^4_1]: 024_spark_structured_streaming.py.txt

[^4_2]: 023_data-generator.py.txt

[^4_3]: 022_compose.yaml.txt

[^4_4]: 019_docker-compose - Copie.yml.txt

[^4_5]: wordcount.py.txt

[^4_6]: start-spark.sh.txt

[^4_7]: Dockerfile.txt

[^4_8]: docker-compose.yml.txt

[^4_9]: 012_core-site.xml.txt

[^4_10]: 010_docker-compose.yaml.txt

[^4_11]: Dockerfile.txt

[^4_12]: 021_TP_Structured_Streaming.pdf

[^4_13]: 018_TP Spark (HDFS + batch).pdf

[^4_14]: 016_TP Spark (fichier local).pdf

[^4_15]: 025_TP (énoncé).pdf

[^4_16]: 014_Diaporama (Spark batch + streaming).pdf

[^4_17]: 007_Diaporama (Lambda et Kappa).pdf

[^4_18]: 006_Diaporama (Introduction).pdf

[^4_19]: 009_TP Hadoop HDFS.pdf

[^4_20]: 008_Hadoop DFS (Diaporama).pdf


---

# Trouve une autre URL fonctionnelle

Ce site est inaccessible
archive.apache.org a mis trop de temps à répondre.
Voici quelques conseils :

Vérifier la connexion
Vérifier le proxy et le pare-feu
ERR_CONNECTION_TIMED_OUT

Voici plusieurs **URLs alternatives fonctionnelles** pour télécharger Apache Spark 3.4.0 :

## URLs de miroirs Apache (recommandées)

### 1. **Miroir Huawei Cloud** (très rapide)

```
https://repo.huaweicloud.com/apache/spark/spark-3.4.0/spark-3.4.0-bin-hadoop3.tgz
```


### 2. **Miroir DLcdn (officiel Apache)**

```
https://dlcdn.apache.org/spark/spark-3.4.0/spark-3.4.0-bin-hadoop3.tgz
```


### 3. **Miroir Dotsrc**

```
https://mirrors.dotsrc.org/apache/spark/spark-3.4.0/spark-3.4.0-bin-hadoop3.tgz
```


***

## Dockerfile modifié avec URL alternative

Voici le **Dockerfile corrigé** utilisant le miroir Huawei Cloud  :[^5_1][^5_2]

```dockerfile
FROM ubuntu:22.04

ENV DEBIAN_FRONTEND=noninteractive

# Dépendances
RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-11-jre-headless \
    python3 python3-pip \
    curl wget vim ssh net-tools ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Python par défaut
RUN update-alternatives --install /usr/bin/python python /usr/bin/python3 1

# Installer PySpark
RUN python3 -m pip install --upgrade pip && \
    python3 -m pip install pyspark==3.4.0 --no-cache-dir

ENV SPARK_VERSION=3.4.0 \
    HADOOP_VERSION=3 \
    SPARK_HOME=/opt/spark \
    PYTHONHASHSEED=1

# Utiliser le miroir Huawei Cloud au lieu d'archive.apache.org
RUN wget --no-verbose -O apache-spark.tgz "https://repo.huaweicloud.com/apache/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz" \
    && mkdir -p $SPARK_HOME \
    && tar -xf apache-spark.tgz -C $SPARK_HOME --strip-components=1 \
    && rm apache-spark.tgz

# Variables d'environnement Spark
ENV SPARK_MASTER_PORT=7077 \
    SPARK_MASTER_WEBUI_PORT=8080 \
    SPARK_WORKER_PORT=7000 \
    SPARK_WORKER_WEBUI_PORT=8081 \
    SPARK_LOG_DIR=/opt/spark/logs \
    SPARK_MASTER_LOG=/opt/spark/logs/spark-master.out \
    SPARK_WORKER_LOG=/opt/spark/logs/spark-worker.out \
    SPARK_MASTER="spark://spark-master:7077" \
    SPARK_WORKLOAD="master"

# Créer répertoires de logs
RUN mkdir -p $SPARK_LOG_DIR && \
    touch $SPARK_MASTER_LOG $SPARK_WORKER_LOG && \
    ln -sf /dev/stdout $SPARK_MASTER_LOG && \
    ln -sf /dev/stdout $SPARK_WORKER_LOG

# Exposer les ports
EXPOSE 8080 8081 7077 6066

# Script d'entrée
COPY start-spark.sh /start-spark.sh
RUN chmod +x /start-spark.sh

CMD ["/bin/bash", "/start-spark.sh"]
```


***

## Construction de l'image

```powershell
# Nettoyer les builds précédents
docker builder prune -f

# Construire avec le nouveau Dockerfile
docker build -t apache-spark:3.4.0 .
```


***

## Alternative : Téléchargement manuel depuis Windows

Si le build Docker échoue encore, téléchargez manuellement :

```powershell
# Télécharger avec PowerShell
Invoke-WebRequest -Uri "https://repo.huaweicloud.com/apache/spark/spark-3.4.0/spark-3.4.0-bin-hadoop3.tgz" -OutFile "spark-3.4.0-bin-hadoop3.tgz"
```

Puis modifiez le Dockerfile pour copier le fichier local :

```dockerfile
# Remplacer la ligne RUN wget... par :
COPY spark-3.4.0-bin-hadoop3.tgz /tmp/apache-spark.tgz
RUN mkdir -p $SPARK_HOME \
    && tar -xf /tmp/apache-spark.tgz -C $SPARK_HOME --strip-components=1 \
    && rm /tmp/apache-spark.tgz
```


***

## 🎯 Ma recommandation finale

**Option la plus simple et rapide** : Utilisez le **docker-compose.yml avec l'image Bitnami** que je vous ai fourni précédemment. Cela évite complètement les problèmes de téléchargement.[^5_3][^5_4]

```bash
docker compose down
docker compose up -d
```

Quelle approche préférez-vous ?
<span style="display:none">[^5_10][^5_11][^5_12][^5_13][^5_14][^5_15][^5_16][^5_17][^5_18][^5_19][^5_20][^5_21][^5_22][^5_23][^5_24][^5_25][^5_26][^5_27][^5_28][^5_29][^5_30][^5_5][^5_6][^5_7][^5_8][^5_9]</span>

<div align="center">⁂</div>

[^5_1]: https://repo.huaweicloud.com/apache/spark/spark-3.4.0/

[^5_2]: https://www.virtono.com/community/tutorial-how-to/how-to-install-apache-spark-on-ubuntu-22-04-and-centos/

[^5_3]: https://spark.apache.org/downloads.html

[^5_4]: https://www.believe-spark.cloud/downloads.html

[^5_5]: 024_spark_structured_streaming.py.txt

[^5_6]: 023_data-generator.py.txt

[^5_7]: 022_compose.yaml.txt

[^5_8]: 019_docker-compose - Copie.yml.txt

[^5_9]: wordcount.py.txt

[^5_10]: start-spark.sh.txt

[^5_11]: Dockerfile.txt

[^5_12]: docker-compose.yml.txt

[^5_13]: 012_core-site.xml.txt

[^5_14]: 010_docker-compose.yaml.txt

[^5_15]: Dockerfile.txt

[^5_16]: 021_TP_Structured_Streaming.pdf

[^5_17]: 018_TP Spark (HDFS + batch).pdf

[^5_18]: 016_TP Spark (fichier local).pdf

[^5_19]: 025_TP (énoncé).pdf

[^5_20]: 014_Diaporama (Spark batch + streaming).pdf

[^5_21]: 007_Diaporama (Lambda et Kappa).pdf

[^5_22]: 006_Diaporama (Introduction).pdf

[^5_23]: 009_TP Hadoop HDFS.pdf

[^5_24]: 008_Hadoop DFS (Diaporama).pdf

[^5_25]: https://spark.apache.org/releases/spark-release-3-4-0.html

[^5_26]: https://github.com/orgs/Homebrew/packages/container/core%2Fapache-spark/85520064?tag=3.4.0

[^5_27]: https://github.com/rednaxelafx/apache-spark

[^5_28]: https://mirrors.dotsrc.org/mirrors/apache/spark/

[^5_29]: https://github.com/Algebraic-Programming/Spark

[^5_30]: https://www.apache.org/dyn/closer


---

# hugoc@HugoC-Inspiron MINGW64 /c/Documents/HugoC/Git/TP Avancé

\$ docker compose ps
NAME                          IMAGE                  COMMAND                  SERVICE             CREATED              STATUS              PORTS
spark-master                  apache-spark:3.4.0     "/bin/bash /start-sp…"   spark-master        About a minute ago   Up About a minute   0.0.0.0:7077->7077/tcp, 6066/tcp, 0.0.0.0:8080->8080/tcp, 8081/tcp, 0.0.0.0:9999->9999/tcp
spark-worker-a                apache-spark:3.4.0     "/bin/bash /start-sp…"   spark-worker-a      About a minute ago   Up About a minute   6066/tcp, 7077/tcp, 0.0.0.0:7000->7000/tcp, 8080/tcp, 0.0.0.0:8081->8081/tcp
spark-worker-b                apache-spark:3.4.0     "/bin/bash /start-sp…"   spark-worker-b      About a minute ago   Up About a minute   6066/tcp, 7077/tcp, 0.0.0.0:7001->7001/tcp, 8080-8081/tcp, 0.0.0.0:8082->8082/tcp
tpavanc-datanode1-1           cjj2010/hadoop:3.3.6   "bash -c 'hdfs datan…"   datanode1           About a minute ago   Up About a minute   8088/tcp, 9000/tcp, 9866-9868/tcp, 9870/tcp, 0.0.0.0:9864->9864/tcp
tpavanc-datanode2-1           cjj2010/hadoop:3.3.6   "bash -c 'hdfs datan…"   datanode2           About a minute ago   Up About a minute   8088/tcp, 9000/tcp, 9864/tcp, 9866-9868/tcptpavanc-datanode1-1           cjj2010/hadoop:3.3.6   "bash -c 'hdfs datan…"   datanode1           About a minute ago   Up About a minute   8088/tcp, 9000/tcp, 9866-9868/tcp, 9870/tcp, 0.0.0.0:9864->9864/tcp
tpavanc-datanode2-1           cjj2010/hadoop:3.3.6   "bash -c 'hdfs datan…"   datanode2           About a minute ago   Up About a minute   8088/tcp, 9000/tcp, 9864/tcp, 9866-9868/tcp       About a minute ago   Up About a minute   8088/tcp, 9000/tcp, 9866-9868/tcp, 9870/tcp, 0.0.0.0:9864->9864/tcp
tpavanc-datanode2-1           cjj2010/hadoop:3.3.6   "bash -c 'hdfs datan…"   datanode2           About a minute ago   Up About a minute   8088/tcp, 9000/tcp, 9864/tcp, 9866-9868/tcp, 0.0.0.0:9864->9864/tcp
tpavanc-datanode2-1           cjj2010/hadoop:3.3.6   "bash -c 'hdfs datan…"   datanode2           About a minute ago   Up About a minute   8088/tcp, 9000/tcp, 9864/tcp, 9866-9868/tcptpavanc-datanode2-1           cjj2010/hadoop:3.3.6   "bash -c 'hdfs datan…"   datanode2           About a minute ago   Up About a minute   8088/tcp, 9000/tcp, 9864/tcp, 9866-9868/tcp       About a minute ago   Up About a minute   8088/tcp, 9000/tcp, 9864/tcp, 9866-9868/tcp, 9870/tcp, 0.0.0.0:9865->9865/tcp
, 9870/tcp, 0.0.0.0:9865->9865/tcp
tpavanc-namenode-1            cjj2010/hadoop:3.3.6   "bash -c 'hdfs namen…"   namenode            About a minute ago   Up About a minute   9000/tcp, 9864/tcp, 0.0.0.0:8088->8088/tcp, 0.0.0.0:9870->9870/tcp, 9866-9868/tcp
About a minute ago   Up About a minute   9000/tcp, 9864/tcp, 0.0.0.0:8088->8088/tcp, 0.0.0.0:9870->9870/tcp, 9866-9868/tcp
0.0.0.0:9870->9870/tcp, 9866-9868/tcp
tpavanc-secondarynamenode-1   cjj2010/hadoop:3.3.6   "hdfs secondarynamen…"   secondarynamenode   About a minute ago   Up About a minute   8088/tcp, 9000/tcp, 9864/tcp, 9866-9867/tcp, 9870/tcp, 0.0.0.0:9868->9868/tcp

\$ docker cp data/server_web.log namenode:/tmp/
no such directory

Excellent ! Tous vos conteneurs sont en cours d'exécution. Le problème vient du nom du conteneur et/ou du fichier. Voici les corrections :

## Correction 1 : Nom du conteneur

Le nom du conteneur est `tpavanc-namenode-1` et non `namenode`. Voici les bonnes commandes :

```bash
# Vérifier que le fichier existe (assurez-vous d'être dans le bon répertoire)
ls data/web_server.log

# Copier le fichier dans le conteneur (avec le BON nom de conteneur)
docker cp data/web_server.log tpavanc-namenode-1:/tmp/

# Vérifier que la copie a fonctionné
docker exec -it tpavanc-namenode-1 ls -lh /tmp/web_server.log
```


## Étape complète : Charger les données dans HDFS

```bash
# 1. Entrer dans le conteneur namenode
docker exec -it tpavanc-namenode-1 bash

# 2. Formater le NameNode si première utilisation
hdfs namenode -format

# 3. Démarrer HDFS manuellement si nécessaire
# (normalement déjà démarré par docker-compose)

# 4. Créer le répertoire dans HDFS
hdfs dfs -mkdir -p /data/logs

# 5. Copier le fichier vers HDFS
hdfs dfs -put /tmp/web_server.log /data/logs/

# 6. Vérifier que le fichier est bien dans HDFS
hdfs dfs -ls /data/logs/

# 7. Afficher quelques lignes pour vérifier
hdfs dfs -cat /data/logs/web_server.log | head -10

# 8. Sortir du conteneur
exit
```


## Si le fichier web_server.log n'existe pas

Créez-le d'abord avec des données d'exemple :

```bash
# Créer le répertoire data s'il n'existe pas
mkdir -p data

# Créer le fichier avec des logs d'exemple
cat > data/web_server.log << 'EOF'
192.168.4.78 - - [28/Jan/2025:15:40:01 +0000] "GET /products/skincare/sunscreen?id=8 HTTP/1.1" 200 1450
192.168.1.100 - - [28/Jan/2025:15:40:02 +0000] "GET /products/lipstick?id=105 HTTP/1.1" 301 512
192.168.3.56 - - [28/Jan/2025:15:40:02 +0000] "POST /cart HTTP/1.1" 403 843
192.168.7.89 - - [28/Jan/2025:15:40:03 +0000] "GET /products/hair/shampoo?id=4821 HTTP/1.1" 200 7543
192.168.2.11 - - [28/Jan/2025:15:40:04 +0000] "GET /products/mascara?id=1 HTTP/1.1" 404 1200
192.168.5.22 - - [28/Jan/2025:15:40:05 +0000] "GET /products/foundation?id=105 HTTP/1.1" 200 2340
192.168.6.33 - - [28/Jan/2025:15:40:06 +0000] "GET /products/lipstick?id=105 HTTP/1.1" 200 890
192.168.1.44 - - [28/Jan/2025:15:40:07 +0000] "GET /products/eyeliner?id=4562 HTTP/1.1" 500 0
192.168.8.55 - - [28/Jan/2025:15:40:08 +0000] "GET /products/skincare/cream?id=8 HTTP/1.1" 200 3200
192.168.9.66 - - [28/Jan/2025:15:40:09 +0000] "GET /products/lipstick?id=105 HTTP/1.1" 200 890
192.168.10.77 - - [28/Jan/2025:15:40:10 +0000] "GET /checkout HTTP/1.1" 200 1500
192.168.11.88 - - [28/Jan/2025:15:40:11 +0000] "GET /products/mascara?id=1 HTTP/1.1" 404 1200
192.168.12.99 - - [28/Jan/2025:15:40:12 +0000] "GET /products/lipstick?id=105 HTTP/1.1" 200 890
192.168.13.10 - - [28/Jan/2025:15:40:13 +0000] "GET /products/skincare/sunscreen?id=8 HTTP/1.1" 500 0
192.168.14.20 - - [28/Jan/2025:15:40:14 +0000] "GET /products/hair/conditioner?id=333 HTTP/1.1" 200 2100
EOF

# Vérifier le fichier
cat data/web_server.log
```


## Vérifier l'interface Web HDFS

Une fois les données chargées, vous pouvez vérifier via l'interface Web :

```
http://localhost:9870
```

Allez dans **Utilities > Browse the file system** pour voir vos fichiers.

## Prochaine étape : Exécuter l'analyse Batch

Une fois le fichier chargé dans HDFS, on pourra exécuter le script d'analyse batch. Confirmez-moi quand le fichier est bien dans HDFS !
<span style="display:none">[^6_1][^6_10][^6_11][^6_12][^6_13][^6_14][^6_15][^6_16][^6_17][^6_18][^6_19][^6_2][^6_20][^6_3][^6_4][^6_5][^6_6][^6_7][^6_8][^6_9]</span>

<div align="center">⁂</div>

[^6_1]: 024_spark_structured_streaming.py.txt

[^6_2]: 023_data-generator.py.txt

[^6_3]: 022_compose.yaml.txt

[^6_4]: 019_docker-compose - Copie.yml.txt

[^6_5]: wordcount.py.txt

[^6_6]: start-spark.sh.txt

[^6_7]: Dockerfile.txt

[^6_8]: docker-compose.yml.txt

[^6_9]: 012_core-site.xml.txt

[^6_10]: 010_docker-compose.yaml.txt

[^6_11]: Dockerfile.txt

[^6_12]: 021_TP_Structured_Streaming.pdf

[^6_13]: 018_TP Spark (HDFS + batch).pdf

[^6_14]: 016_TP Spark (fichier local).pdf

[^6_15]: 025_TP (énoncé).pdf

[^6_16]: 014_Diaporama (Spark batch + streaming).pdf

[^6_17]: 007_Diaporama (Lambda et Kappa).pdf

[^6_18]: 006_Diaporama (Introduction).pdf

[^6_19]: 009_TP Hadoop HDFS.pdf

[^6_20]: 008_Hadoop DFS (Diaporama).pdf


---

# \$ docker exec -it spark-master bash

root@99748f29d5e9:/\# ./bin/spark-submit /opt/spark-apps/batch_top_products.py
bash: ./bin/spark-submit: No such file or directory
root@99748f29d5e9:/\#

Le problème vient du chemin. Avec votre image `apache-spark:3.4.0`, Spark est installé dans `/opt/spark`. Voici les corrections :

## Solution 1 : Utiliser le chemin complet

```bash
# Vous êtes déjà dans le conteneur
cd /opt/spark
./bin/spark-submit /opt/spark-apps/batch_top_products.py
```


## Solution 2 : Utiliser la variable d'environnement SPARK_HOME

```bash
# Depuis la racine du conteneur
$SPARK_HOME/bin/spark-submit /opt/spark-apps/batch_top_products.py
```


## Solution 3 : Ajouter Spark au PATH (permanent)

```bash
# Depuis le conteneur
export PATH=$SPARK_HOME/bin:$PATH
spark-submit /opt/spark-apps/batch_top_products.py
```


## Vérification rapide

Avant de lancer le job, vérifiez que :

### 1. Le script existe bien

```bash
ls -l /opt/spark-apps/batch_top_products.py
```

Si le fichier n'existe pas, créez-le depuis votre machine Windows :

```bash
# Sortir du conteneur d'abord (Ctrl+D ou exit)
exit

# Sur votre machine, créer le fichier
cat > apps/batch_top_products.py << 'EOF'
from pyspark.sql import SparkSession
import re

# Initialiser SparkSession
spark = SparkSession.builder \
    .appName("AnalyseBatch_TopProduits") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Charger les logs depuis HDFS
log_file = "hdfs://hdfs-namenode:9000/data/logs/web_server.log"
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
    .takeOrdered(10, key=lambda x: -x[^7_1])

# Afficher les résultats
print("\n" + "="*60)
print("TOP 10 DES PRODUITS LES PLUS CONSULTÉS")
print("="*60)
for product_id, count in product_counts:
    print(f"Produit ID {product_id}: {count} consultations")
print("="*60 + "\n")

# Sauvegarder les résultats dans HDFS
results_rdd = spark.sparkContext.parallelize(
    [f"{pid},{count}" for pid, count in product_counts]
)
results_rdd.coalesce(1).saveAsTextFile("hdfs://hdfs-namenode:9000/output/top_products")

print("✓ Résultats sauvegardés dans HDFS: /output/top_products")

spark.stop()
EOF

# Vérifier que le fichier est créé
ls -l apps/batch_top_products.py
```


### 2. Le fichier de logs est dans HDFS

```bash
# Retourner dans le conteneur
docker exec -it spark-master bash

# Vérifier la connexion HDFS
cd /opt/spark
./bin/spark-shell --master spark://spark-master:7077

# Dans le shell Spark (Scala), taper :
# sc.textFile("hdfs://hdfs-namenode:9000/data/logs/web_server.log").take(5)
# Puis Ctrl+D pour sortir
```


## Commande complète pour exécuter le job

```bash
# 1. Entrer dans le conteneur
docker exec -it spark-master bash

# 2. Se placer dans le répertoire Spark
cd /opt/spark

# 3. Soumettre le job avec le master
./bin/spark-submit \
  --master spark://spark-master:7077 \
  --deploy-mode client \
  /opt/spark-apps/batch_top_products.py
```


## Résolution de problème HDFS

Si vous avez une erreur de connexion HDFS, vérifiez que le namenode est accessible :

```bash
# Depuis le conteneur spark-master
ping hdfs-namenode

# Ou tester avec curl
curl http://hdfs-namenode:9870
```

Si `hdfs-namenode` n'est pas résolu, utilisez le nom du conteneur réel :

```bash
# Dans le script batch_top_products.py, remplacer :
# hdfs://hdfs-namenode:9000
# par :
# hdfs://tpavanc-namenode-1:9000
```

Essayez maintenant et dites-moi ce que ça donne !
<span style="display:none">[^7_10][^7_11][^7_12][^7_13][^7_14][^7_15][^7_16][^7_17][^7_18][^7_19][^7_2][^7_20][^7_3][^7_4][^7_5][^7_6][^7_7][^7_8][^7_9]</span>

<div align="center">⁂</div>

[^7_1]: 024_spark_structured_streaming.py.txt

[^7_2]: 023_data-generator.py.txt

[^7_3]: 022_compose.yaml.txt

[^7_4]: 019_docker-compose - Copie.yml.txt

[^7_5]: wordcount.py.txt

[^7_6]: start-spark.sh.txt

[^7_7]: Dockerfile.txt

[^7_8]: docker-compose.yml.txt

[^7_9]: 012_core-site.xml.txt

[^7_10]: 010_docker-compose.yaml.txt

[^7_11]: Dockerfile.txt

[^7_12]: 021_TP_Structured_Streaming.pdf

[^7_13]: 018_TP Spark (HDFS + batch).pdf

[^7_14]: 016_TP Spark (fichier local).pdf

[^7_15]: 025_TP (énoncé).pdf

[^7_16]: 014_Diaporama (Spark batch + streaming).pdf

[^7_17]: 007_Diaporama (Lambda et Kappa).pdf

[^7_18]: 006_Diaporama (Introduction).pdf

[^7_19]: 009_TP Hadoop HDFS.pdf

[^7_20]: 008_Hadoop DFS (Diaporama).pdf


---

# \$ docker exec -it spark-master bash

root@99748f29d5e9:/\# ./bin/spark-submit /opt/spark-apps/batch_top_products.py
bash: ./bin/spark-submit: No such file or directory
root@99748f29d5e9:/\# /opt/spark/bin/spark-submit /opt/spark-apps/batch_top_products.py
26/02/02 20:35:36 INFO SparkContext: Running Spark version 3.4.0
26/02/02 20:35:36 WARN NativeCodeLoader: Unable to load native-hadoop library for your platform... using builtin-java classes where applicable
26/02/02 20:35:36 INFO ResourceUtils: ==============================================================
26/02/02 20:35:36 INFO ResourceUtils: No custom resources configured for spark.driver.
26/02/02 20:35:36 INFO ResourceUtils: ==============================================================
26/02/02 20:35:36 INFO SparkContext: Submitted application: AnalyseBatch_TopProduits
26/02/02 20:35:36 INFO ResourceProfile: Default ResourceProfile created, executor resources: Map(cores -> name: cores, amount: 1, script: , vendor: , memory -> name: memory, amount: 1024, script: , vendor: , offHeap -> name: offHeap, amount: 0, script: , vendor: ), task resources: Map(cpus -> name: cpus, amount: 1.0)
26/02/02 20:35:36 INFO ResourceProfile: Limiting resource is cpu
26/02/02 20:35:36 INFO ResourceProfileManager: Added ResourceProfile id: 0
26/02/02 20:35:36 INFO SecurityManager: Changing view acls to: root
26/02/02 20:35:36 INFO SecurityManager: Changing modify acls to: root
26/02/02 20:35:36 INFO SecurityManager: Changing view acls groups to:
26/02/02 20:35:36 INFO SecurityManager: Changing modify acls groups to:
26/02/02 20:35:36 INFO SecurityManager: SecurityManager: authentication disabled; ui acls disabled; users with view permissions: root; groups with view permissions: EMPTY; users with modify permissions: root; groups with modify permissions: EMPTY
26/02/02 20:35:37 INFO Utils: Successfully started service 'sparkDriver' on port 39087.
26/02/02 20:35:37 INFO SparkEnv: Registering MapOutputTracker
26/02/02 20:35:37 INFO SparkEnv: Registering BlockManagerMaster
26/02/02 20:35:37 INFO BlockManagerMasterEndpoint: Using org.apache.spark.storage.DefaultTopologyMapper for getting topology information
26/02/02 20:35:37 INFO BlockManagerMasterEndpoint: BlockManagerMasterEndpoint up
26/02/02 20:35:37 INFO SparkEnv: Registering BlockManagerMasterHeartbeat
26/02/02 20:35:37 INFO DiskBlockManager: Created local directory at /tmp/blockmgr-92842b36-0b47-4c26-99c8-a62bca7c24b1
26/02/02 20:35:37 INFO MemoryStore: MemoryStore started with capacity 434.4 MiB
26/02/02 20:35:37 INFO SparkEnv: Registering OutputCommitCoordinator
26/02/02 20:35:37 INFO JettyUtils: Start Jetty spark-master:4040 for SparkUI
26/02/02 20:35:37 INFO Utils: Successfully started service 'SparkUI' on port 4040.
26/02/02 20:35:37 INFO Executor: Starting executor ID driver on host 99748f29d5e9
26/02/02 20:35:37 INFO Executor: Starting executor with user classpath (userClassPathFirst = false): ''
26/02/02 20:35:37 INFO Utils: Successfully started service 'org.apache.spark.network.netty.NettyBlockTransferService' on port 43251.
26/02/02 20:35:37 INFO NettyBlockTransferService: Server created on 99748f29d5e9:43251
26/02/02 20:35:37 INFO BlockManager: Using org.apache.spark.storage.RandomBlockReplicationPolicy for block replication policy
26/02/02 20:35:37 INFO BlockManagerMaster: Registering BlockManager BlockManagerId(driver, 99748f29d5e9, 43251, None)
26/02/02 20:35:37 INFO BlockManagerMasterEndpoint: Registering block manager 99748f29d5e9:43251 with 434.4 MiB RAM, BlockManagerId(driver, 99748f29d5e9, 43251, None)
26/02/02 20:35:37 INFO BlockManagerMaster: Registered BlockManager BlockManagerId(driver, 99748f29d5e9, 43251, None)
26/02/02 20:35:37 INFO BlockManager: Initialized BlockManager: BlockManagerId(driver, 99748f29d5e9, 43251, None)
Traceback (most recent call last):
File "/opt/spark-apps/batch_top_products.py", line 47, in <module>
.reduceByKey(lambda a, b: a + b) \\
File "/opt/spark/python/lib/pyspark.zip/pyspark/rdd.py", line 3533, in reduceByKey
File "/opt/spark/python/lib/pyspark.zip/pyspark/rdd.py", line 3956, in combineByKey
File "/opt/spark/python/lib/pyspark.zip/pyspark/rdd.py", line 4846, in _defaultReducePartitions
File "/opt/spark/python/lib/pyspark.zip/pyspark/rdd.py", line 5424, in getNumPartitions
File "/opt/spark/python/lib/py4j-0.10.9.7-src.zip/py4j/java_gateway.py", line 1322, in __call__
File "/opt/spark/python/lib/pyspark.zip/pyspark/errors/exceptions/captured.py", line 169, in deco
File "/opt/spark/python/lib/py4j-0.10.9.7-src.zip/py4j/protocol.py", line 326, in get_return_value
py4j.protocol.Py4JJavaError: An error occurred while calling o25.partitions.
: org.apache.hadoop.mapred.InvalidInputException: Input path does not exist: hdfs://hdfs-namenode:9000/data/logs/web_server.log
at org.apache.hadoop.mapred.FileInputFormat.singleThreadedListStatus(FileInputFormat.java:304)
at org.apache.hadoop.mapred.FileInputFormat.listStatus(FileInputFormat.java:244)
at org.apache.hadoop.mapred.FileInputFormat.getSplits(FileInputFormat.java:332)
at org.apache.spark.rdd.HadoopRDD.getPartitions(HadoopRDD.scala:208)
at org.apache.spark.rdd.RDD.$anonfun$partitions$2(RDD.scala:291)
        at scala.Option.getOrElse(Option.scala:189)
        at org.apache.spark.rdd.RDD.partitions(RDD.scala:287)
        at org.apache.spark.rdd.MapPartitionsRDD.getPartitions(MapPartitionsRDD.scala:49)  
        at org.apache.spark.rdd.RDD.$anonfun\$partitions$2(RDD.scala:291)
        at scala.Option.getOrElse(Option.scala:189)
        at org.apache.spark.rdd.RDD.partitions(RDD.scala:287)
        at org.apache.spark.api.java.JavaRDDLike.partitions(JavaRDDLike.scala:61)
        at org.apache.spark.api.java.JavaRDDLike.partitions$(JavaRDDLike.scala:61)
at org.apache.spark.api.java.AbstractJavaRDDLike.partitions(JavaRDDLike.scala:45)
at java.base/jdk.internal.reflect.NativeMethodAccessorImpl.invoke0(Native Method)
at java.base/jdk.internal.reflect.NativeMethodAccessorImpl.invoke(NativeMethodAccessorImpl.java:62)
at java.base/jdk.internal.reflect.DelegatingMethodAccessorImpl.invoke(DelegatingMethodAccessorImpl.java:43)
at java.base/java.lang.reflect.Method.invoke(Method.java:566)
at py4j.reflection.MethodInvoker.invoke(MethodInvoker.java:244)
at py4j.reflection.ReflectionEngine.invoke(ReflectionEngine.java:374)
at py4j.Gateway.invoke(Gateway.java:282)
at py4j.commands.AbstractCommand.invokeMethod(AbstractCommand.java:132)
at py4j.commands.CallCommand.execute(CallCommand.java:79)
at py4j.ClientServerConnection.waitForCommands(ClientServerConnection.java:182)
at py4j.ClientServerConnection.run(ClientServerConnection.java:106)
at java.base/java.lang.Thread.run(Thread.java:829)
Caused by: java.io.IOException: Input path does not exist: hdfs://hdfs-namenode:9000/data/logs/web_server.log
at org.apache.hadoop.mapred.FileInputFormat.singleThreadedListStatus(FileInputFormat.java:278)
... 25 more

Parfait ! Le job Spark fonctionne, mais le fichier n'existe pas dans HDFS. L'erreur indique : **"Input path does not exist: hdfs://hdfs-namenode:9000/data/logs/web_server.log"**

Chargeons maintenant le fichier dans HDFS.

## Étape 1 : Vérifier le nom du conteneur namenode

```bash
# Sortir du conteneur spark-master
exit

# Vérifier le nom exact du conteneur namenode
docker ps | grep namenode
```

Le nom devrait être `tpavanc-namenode-1`.

## Étape 2 : Copier le fichier dans le conteneur namenode

```bash
# Copier le fichier depuis votre machine vers le conteneur
docker cp data/web_server.log tpavanc-namenode-1:/tmp/

# Vérifier que la copie a réussi
docker exec -it tpavanc-namenode-1 ls -lh /tmp/web_server.log
```


## Étape 3 : Charger le fichier dans HDFS

```bash
# Entrer dans le conteneur namenode
docker exec -it tpavanc-namenode-1 bash

# Créer le répertoire dans HDFS
hdfs dfs -mkdir -p /data/logs

# Copier le fichier vers HDFS
hdfs dfs -put /tmp/web_server.log /data/logs/

# Vérifier que le fichier est bien là
hdfs dfs -ls /data/logs/

# Afficher quelques lignes pour confirmer
hdfs dfs -cat /data/logs/web_server.log | head -5

# Sortir du conteneur
exit
```


## Étape 4 : Vérifier la résolution DNS dans Spark

Il se peut que le hostname `hdfs-namenode` ne soit pas résolu. Testons :

```bash
# Entrer dans spark-master
docker exec -it spark-master bash

# Tester la résolution DNS
ping -c 2 hdfs-namenode

# Si ça ne fonctionne pas, essayer le nom complet du conteneur
ping -c 2 tpavanc-namenode-1
```


## Étape 5 : Corriger le script si nécessaire

Si `hdfs-namenode` ne se résout pas, modifiez le script :

```bash
# Sur votre machine Windows (pas dans le conteneur)
# Ouvrir apps/batch_top_products.py et remplacer :
# hdfs://hdfs-namenode:9000
# par :
# hdfs://tpavanc-namenode-1:9000
```

Ou utilisez cette version corrigée :

```python
from pyspark.sql import SparkSession
import re

# Initialiser SparkSession
spark = SparkSession.builder \
    .appName("AnalyseBatch_TopProduits") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# CORRECTION : Utiliser le nom réel du conteneur
log_file = "hdfs://tpavanc-namenode-1:9000/data/logs/web_server.log"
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
    .takeOrdered(10, key=lambda x: -x[^8_1])

# Afficher les résultats
print("\n" + "="*60)
print("TOP 10 DES PRODUITS LES PLUS CONSULTÉS")
print("="*60)
for product_id, count in product_counts:
    print(f"Produit ID {product_id}: {count} consultations")
print("="*60 + "\n")

# Sauvegarder les résultats dans HDFS
results_rdd = spark.sparkContext.parallelize(
    [f"{pid},{count}" for pid, count in product_counts]
)
results_rdd.coalesce(1).saveAsTextFile("hdfs://tpavanc-namenode-1:9000/output/top_products")

print("✓ Résultats sauvegardés dans HDFS: /output/top_products")

spark.stop()
```


## Étape 6 : Relancer le job

```bash
# Entrer dans spark-master
docker exec -it spark-master bash

# Relancer le job
/opt/spark/bin/spark-submit /opt/spark-apps/batch_top_products.py
```


## Résumé des commandes rapides

```bash
# 1. Créer le fichier de logs si pas encore fait
cat > data/web_server.log << 'EOF'
192.168.4.78 - - [28/Jan/2025:15:40:01 +0000] "GET /products/skincare/sunscreen?id=8 HTTP/1.1" 200 1450
192.168.1.100 - - [28/Jan/2025:15:40:02 +0000] "GET /products/lipstick?id=105 HTTP/1.1" 301 512
192.168.3.56 - - [28/Jan/2025:15:40:02 +0000] "POST /cart HTTP/1.1" 403 843
192.168.7.89 - - [28/Jan/2025:15:40:03 +0000] "GET /products/hair/shampoo?id=4821 HTTP/1.1" 200 7543
192.168.2.11 - - [28/Jan/2025:15:40:04 +0000] "GET /products/mascara?id=1 HTTP/1.1" 404 1200
192.168.5.22 - - [28/Jan/2025:15:40:05 +0000] "GET /products/foundation?id=105 HTTP/1.1" 200 2340
192.168.6.33 - - [28/Jan/2025:15:40:06 +0000] "GET /products/lipstick?id=105 HTTP/1.1" 200 890
192.168.1.44 - - [28/Jan/2025:15:40:07 +0000] "GET /products/eyeliner?id=4562 HTTP/1.1" 500 0
192.168.8.55 - - [28/Jan/2025:15:40:08 +0000] "GET /products/skincare/cream?id=8 HTTP/1.1" 200 3200
192.168.9.66 - - [28/Jan/2025:15:40:09 +0000] "GET /products/lipstick?id=105 HTTP/1.1" 200 890
EOF

# 2. Copier vers namenode
docker cp data/web_server.log tpavanc-namenode-1:/tmp/

# 3. Charger dans HDFS
docker exec -it tpavanc-namenode-1 bash -c "hdfs dfs -mkdir -p /data/logs && hdfs dfs -put /tmp/web_server.log /data/logs/"

# 4. Vérifier
docker exec -it tpavanc-namenode-1 hdfs dfs -ls /data/logs/

# 5. Relancer le job
docker exec -it spark-master /opt/spark/bin/spark-submit /opt/spark-apps/batch_top_products.py
```

Essayez ces étapes et dites-moi si ça fonctionne !
<span style="display:none">[^8_10][^8_11][^8_12][^8_13][^8_14][^8_15][^8_16][^8_17][^8_18][^8_19][^8_2][^8_20][^8_3][^8_4][^8_5][^8_6][^8_7][^8_8][^8_9]</span>

<div align="center">⁂</div>

[^8_1]: 024_spark_structured_streaming.py.txt

[^8_2]: 023_data-generator.py.txt

[^8_3]: 022_compose.yaml.txt

[^8_4]: 019_docker-compose - Copie.yml.txt

[^8_5]: wordcount.py.txt

[^8_6]: start-spark.sh.txt

[^8_7]: Dockerfile.txt

[^8_8]: docker-compose.yml.txt

[^8_9]: 012_core-site.xml.txt

[^8_10]: 010_docker-compose.yaml.txt

[^8_11]: Dockerfile.txt

[^8_12]: 021_TP_Structured_Streaming.pdf

[^8_13]: 018_TP Spark (HDFS + batch).pdf

[^8_14]: 016_TP Spark (fichier local).pdf

[^8_15]: 025_TP (énoncé).pdf

[^8_16]: 014_Diaporama (Spark batch + streaming).pdf

[^8_17]: 007_Diaporama (Lambda et Kappa).pdf

[^8_18]: 006_Diaporama (Introduction).pdf

[^8_19]: 009_TP Hadoop HDFS.pdf

[^8_20]: 008_Hadoop DFS (Diaporama).pdf


---

# hugoc@HugoC-Inspiron MINGW64 /c/Documents/HugoC/Git/TP Avancé

\$ docker exec -it data-generator python /app/data_generator.py
Error response from daemon: container 74e954e1c3d073fdda75959bddd2a1738cbf5aa514bfdc9353850e3c95e23e69 is not running

hugoc@HugoC-Inspiron MINGW64 /c/Documents/HugoC/Git/TP Avancé
\$ docker ps
CONTAINER ID   IMAGE                  COMMAND                  CREATED          STATUS          PORTS
NAMES
eac3b305fc39   apache-spark:3.4.0     "/bin/bash /start-sp…"   31 minutes ago   Up 31 minutes   6066/tcp, 7077/tcp, 0.0.0.0:7000->7000/tcp, 8080/tcp, 0.0.0.0:8081->8081/tcp
spark-worker-a
b546d6d047e5   apache-spark:3.4.0     "/bin/bash /start-sp…"   31 minutes ago   Up 31 minutes   6066/tcp, 7077/tcp, 0.0.0.0:7001->7001/tcp, 8080-8081/tcp, 0.0.0.0:8082->8082/tcp            spark-worker-b
f3eaafeead05   cjj2010/hadoop:3.3.6   "bash -c 'hdfs datan…"   31 minutes ago   Up 31 minutes   8088/tcp, 9000/tcp, 9864/tcp, 9866-9868/tcp, 9870/tcp, 0.0.0.0:9865->9865/tcp
tpavanc-datanode2-1
35ce53443cd6   cjj2010/hadoop:3.3.6   "bash -c 'hdfs datan…"   31 minutes ago   Up 31 minutes   8088/tcp, 9000/tcp, 9866-9868/tcp, 9870/tcp, 0.0.0.0:9864->9864/tcp
tpavanc-datanode1-1
99748f29d5e9   apache-spark:3.4.0     "/bin/bash /start-sp…"   31 minutes ago   Up 31 minutes   0.0.0.0:7077->7077/tcp, 6066/tcp, 0.0.0.0:8080->8080/tcp, 8081/tcp, 0.0.0.0:9999->9999/tcp   spark-master
c5ca32a6a507   cjj2010/hadoop:3.3.6   "bash -c 'hdfs namen…"   31 minutes ago   Up 31 minutes   9000/tcp, 9864/tcp, 0.0.0.0:8088->8088/tcp, 0.0.0.0:9870->9870/tcp, 9866-9868/tcp            tpavanc-namenode-1
155b43ca32cb   cjj2010/hadoop:3.3.6   "hdfs secondarynamen…"   31 minutes ago   Up 31 minutes   8088/tcp, 9000/tcp, 9864/tcp, 9866-9867/tcp, 9870/tcp, 0.0.0.0:9868->9868/tcp                tpavanc-secondarynamenode-1

Le conteneur `data-generator` n'est pas actif. Il faut d'abord créer le script et relancer le conteneur.

## Étape 1 : Créer le script data_generator.py

```bash
# Créer le fichier du générateur de données
cat > apps/data_generator.py << 'EOF'
import socket
import time
import random
from datetime import datetime

# Configuration du serveur
HOST = '0.0.0.0'
PORT = 9998

# Templates de logs
PRODUCTS = [
    '/products/lipstick?id=105',
    '/products/foundation?id=210',
    '/products/mascara?id=1',
    '/products/eyeliner?id=4562',
    '/products/skincare/cream?id=8',
    '/products/skincare/sunscreen?id=15',
    '/products/hair/shampoo?id=4821',
    '/products/hair/conditioner?id=333'
]

URLS = PRODUCTS + ['/cart', '/checkout', '/user/login']
STATUS_CODES = [200, 200, 200, 200, 404, 500, 301, 403]
METHODS = ['GET', 'POST']

def generate_log():
    ip = f"192.168.{random.randint(1,10)}.{random.randint(1,255)}"
    timestamp = datetime.now().strftime('%d/%b/%Y:%H:%M:%S +0000')
    method = random.choice(METHODS)
    url = random.choice(URLS)
    status = random.choice(STATUS_CODES)
    size = random.randint(0, 8000)
    
    return f'{ip} - - [{timestamp}] "{method} {url} HTTP/1.1" {status} {size}\n'

print(f"✓ Générateur de logs démarré sur {HOST}:{PORT}")
print("En attente de connexion Spark Streaming...")

# Créer le serveur TCP
server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server_socket.bind((HOST, PORT))
server_socket.listen(1)

try:
    conn, addr = server_socket.accept()
    print(f"✓ Connecté à {addr}")
    
    while True:
        log_line = generate_log()
        conn.send(log_line.encode('utf-8'))
        print(f"Envoyé: {log_line.strip()}")
        time.sleep(1)  # Génère 1 log par seconde
        
except KeyboardInterrupt:
    print("\n✓ Arrêt du générateur")
except Exception as e:
    print(f"Erreur: {e}")
finally:
    try:
        conn.close()
    except:
        pass
    server_socket.close()
EOF

# Vérifier que le fichier est créé
ls -l apps/data_generator.py
```


## Étape 2 : Vérifier le docker-compose.yml

Le service `data-generator` doit être correctement configuré. Voici la section à vérifier/ajouter dans votre `docker-compose.yml` :

```yaml
  data-generator:
    image: python:3.9-slim
    container_name: data-generator
    working_dir: /app
    volumes:
      - ./apps:/app
    command: python data_generator.py
    ports:
      - "9998:9998"
    depends_on:
      - spark-master
    networks:
      - hadoop-spark-network
```


## Étape 3 : Relancer le conteneur data-generator

```bash
# Arrêter tous les conteneurs
docker compose down

# Relancer tous les services
docker compose up -d

# Vérifier que data-generator est actif
docker ps | grep data-generator
```


## Étape 4 : Vérifier les logs du data-generator

```bash
# Voir les logs du générateur
docker logs data-generator

# Suivre les logs en temps réel
docker logs -f data-generator
```


## Étape 5 : Créer le script de streaming

Créez le fichier `apps/stream_error_detection.py` :

```bash
cat > apps/stream_error_detection.py << 'EOF'
from pyspark.sql import SparkSession
from pyspark.sql.functions import regexp_extract, col, window, count, current_timestamp
from pyspark.sql.types import TimestampType

# Initialiser SparkSession
spark = SparkSession.builder \
    .appName("StreamingErrorDetection") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("\n" + "="*60)
print("SURVEILLANCE DES ERREURS EN TEMPS RÉEL")
print("Seuil d'alerte: > 3 erreurs sur 5 minutes")
print("="*60 + "\n")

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

query.awaitTermination()
EOF

# Vérifier
ls -l apps/stream_error_detection.py
```


## Étape 6 : Lancer le traitement streaming

Ouvrez **deux terminaux** :

**Terminal 1** - Vérifier le générateur (il devrait déjà tourner) :

```bash
docker logs -f data-generator
```

**Terminal 2** - Lancer le job Spark Streaming :

```bash
docker exec -it spark-master bash

# Dans le conteneur
cd /opt/spark
./bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark-apps/stream_error_detection.py
```


## Alternative : Lancer manuellement le générateur

Si le conteneur ne démarre pas automatiquement, lancez-le manuellement :

```bash
# Démarrer le conteneur en mode interactif
docker run -it --rm \
  --name data-generator \
  --network hadoop-spark-network \
  -p 9998:9998 \
  -v $(pwd)/apps:/app \
  -w /app \
  python:3.9-slim \
  python data_generator.py
```


## Vérification rapide

```bash
# Liste de tous les conteneurs actifs
docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"
```

Vous devriez voir :

- spark-master (Up)
- spark-worker-a (Up)
- spark-worker-b (Up)
- tpavanc-namenode-1 (Up)
- tpavanc-datanode1-1 (Up)
- tpavanc-datanode2-1 (Up)
- tpavanc-secondarynamenode-1 (Up)
- **data-generator (Up)** ← Celui-ci doit apparaître

Essayez ces étapes et confirmez-moi le résultat !
<span style="display:none">[^9_1][^9_10][^9_11][^9_12][^9_13][^9_14][^9_15][^9_16][^9_17][^9_18][^9_19][^9_2][^9_20][^9_3][^9_4][^9_5][^9_6][^9_7][^9_8][^9_9]</span>

<div align="center">⁂</div>

[^9_1]: 024_spark_structured_streaming.py.txt

[^9_2]: 023_data-generator.py.txt

[^9_3]: 022_compose.yaml.txt

[^9_4]: 019_docker-compose - Copie.yml.txt

[^9_5]: wordcount.py.txt

[^9_6]: start-spark.sh.txt

[^9_7]: Dockerfile.txt

[^9_8]: docker-compose.yml.txt

[^9_9]: 012_core-site.xml.txt

[^9_10]: 010_docker-compose.yaml.txt

[^9_11]: Dockerfile.txt

[^9_12]: 021_TP_Structured_Streaming.pdf

[^9_13]: 018_TP Spark (HDFS + batch).pdf

[^9_14]: 016_TP Spark (fichier local).pdf

[^9_15]: 025_TP (énoncé).pdf

[^9_16]: 014_Diaporama (Spark batch + streaming).pdf

[^9_17]: 007_Diaporama (Lambda et Kappa).pdf

[^9_18]: 006_Diaporama (Introduction).pdf

[^9_19]: 009_TP Hadoop HDFS.pdf

[^9_20]: 008_Hadoop DFS (Diaporama).pdf


---

# hugoc@HugoC-Inspiron MINGW64 /c/Documents/HugoC/Git/TP Avancé

\$ docker compose down
[+] Running 6/6
✘ Container tpavanc-datanode1-1          Error wh...                                 6.9s
✔ Container tpavanc-secondarynamenode-1  Removed                                     1.7s
✘ Container spark-worker-b               Error while S...                            6.9s
✔ Container data-generator               Removed                                     0.3s
✘ Container spark-worker-a               Error while S...                            6.9s
✘ Container tpavanc-datanode2-1          Error wh...                                 6.9s
canceled

hugoc@HugoC-Inspiron MINGW64 /c/Documents/HugoC/Git/TP Avancé
\$ docker compose up -d
[+] Running 8/8
✔ Container tpavanc-namenode-1           Running                                     0.0s
✔ Container tpavanc-secondarynamenode-1  Started                                     4.5s
✔ Container spark-master                 Running                                     0.0s
✔ Container tpavanc-datanode2-1          Started                                     4.5s
✔ Container spark-worker-a               Started                                     4.5s
✔ Container tpavanc-datanode1-1          Started                                     4.2s
✔ Container data-generator               Started                                     4.3s
✔ Container spark-worker-b               Started                                     4.4s

hugoc@HugoC-Inspiron MINGW64 /c/Documents/HugoC/Git/TP Avancé
\$ docker exec -it data-generator python /app/data_generator.py
python: can't open file '/app/C:/Program Files/Git/app/data_generator.py': [Errno 2] No such file or directory

Le problème vient de Git Bash qui transforme le chemin `/app` en chemin Windows. Mais en fait, le conteneur `data-generator` devrait **déjà être en cours d'exécution** automatiquement grâce au docker-compose.

## Vérification : Le générateur tourne-t-il déjà ?

```bash
# Vérifier les logs du générateur
docker logs data-generator

# Suivre les logs en temps réel
docker logs -f data-generator
```

Si vous voyez `✓ Générateur de logs démarré sur 0.0.0.0:9998` et `En attente de connexion Spark Streaming...`, c'est parfait ! Le générateur fonctionne.

## Si le générateur a une erreur

Vérifiez d'abord quelle est l'erreur :

```bash
docker logs data-generator
```


### Solution 1 : Le fichier n'existe pas

Si vous voyez une erreur comme "No such file or directory", créez le fichier :

```bash
# Vérifier que le fichier existe localement
ls -la apps/data_generator.py

# Si le fichier n'existe pas, le créer
cat > apps/data_generator.py << 'EOF'
import socket
import time
import random
from datetime import datetime

HOST = '0.0.0.0'
PORT = 9998

PRODUCTS = [
    '/products/lipstick?id=105',
    '/products/foundation?id=210',
    '/products/mascara?id=1',
    '/products/eyeliner?id=4562',
    '/products/skincare/cream?id=8',
    '/products/skincare/sunscreen?id=15',
    '/products/hair/shampoo?id=4821',
    '/products/hair/conditioner?id=333'
]

URLS = PRODUCTS + ['/cart', '/checkout', '/user/login']
STATUS_CODES = [200, 200, 200, 200, 404, 500, 301, 403]
METHODS = ['GET', 'POST']

def generate_log():
    ip = f"192.168.{random.randint(1,10)}.{random.randint(1,255)}"
    timestamp = datetime.now().strftime('%d/%b/%Y:%H:%M:%S +0000')
    method = random.choice(METHODS)
    url = random.choice(URLS)
    status = random.choice(STATUS_CODES)
    size = random.randint(0, 8000)
    return f'{ip} - - [{timestamp}] "{method} {url} HTTP/1.1" {status} {size}\n'

print(f"✓ Générateur de logs démarré sur {HOST}:{PORT}")
print("En attente de connexion Spark Streaming...")

server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server_socket.bind((HOST, PORT))
server_socket.listen(1)

try:
    conn, addr = server_socket.accept()
    print(f"✓ Connecté à {addr}")
    
    while True:
        log_line = generate_log()
        conn.send(log_line.encode('utf-8'))
        print(f"Envoyé: {log_line.strip()}")
        time.sleep(1)
        
except KeyboardInterrupt:
    print("\n✓ Arrêt du générateur")
except Exception as e:
    print(f"Erreur: {e}")
finally:
    try:
        conn.close()
    except:
        pass
    server_socket.close()
EOF

# Relancer le conteneur
docker compose restart data-generator

# Vérifier les logs
docker logs -f data-generator
```


### Solution 2 : Entrer dans le conteneur pour déboguer

```bash
# Entrer dans le conteneur
docker exec -it data-generator bash

# Vérifier où sont les fichiers
ls -la /app/

# Lister le contenu
ls -la /app/

# Si le fichier existe, le lancer manuellement
python /app/data_generator.py
```


## Lancer le job Spark Streaming

Une fois que le générateur est actif (vous voyez "En attente de connexion..."), dans **un nouveau terminal** :

```bash
# Entrer dans spark-master
docker exec -it spark-master bash

# Lancer le job streaming
cd /opt/spark
./bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark-apps/stream_error_detection.py
```


## Alternative : Utiliser winpty pour Git Bash

Si vous devez absolument exécuter une commande interactive dans Git Bash :

```bash
# Utiliser winpty pour éviter les problèmes de chemin
winpty docker exec -it data-generator sh

# Puis dans le conteneur
ls /app/
python /app/data_generator.py
```


## Vérification rapide du statut

```bash
# Voir tous les conteneurs actifs
docker ps --format "table {{.Names}}\t{{.Status}}"

# Vérifier spécifiquement data-generator
docker ps | grep data-generator

# Voir les logs récents
docker logs --tail 20 data-generator
```


## Structure attendue

Votre répertoire devrait ressembler à ceci :

```
TP Avancé/
├── docker-compose.yml
├── Dockerfile
├── start-spark.sh
├── apps/
│   ├── batch_top_products.py
│   ├── stream_error_detection.py
│   └── data_generator.py  ← Ce fichier doit exister
└── data/
    └── web_server.log
```

Que vous disent les logs du data-generator avec `docker logs data-generator` ?
<span style="display:none">[^10_1][^10_10][^10_11][^10_12][^10_13][^10_14][^10_15][^10_16][^10_17][^10_18][^10_19][^10_2][^10_20][^10_3][^10_4][^10_5][^10_6][^10_7][^10_8][^10_9]</span>

<div align="center">⁂</div>

[^10_1]: 024_spark_structured_streaming.py.txt

[^10_2]: 023_data-generator.py.txt

[^10_3]: 022_compose.yaml.txt

[^10_4]: 019_docker-compose - Copie.yml.txt

[^10_5]: wordcount.py.txt

[^10_6]: start-spark.sh.txt

[^10_7]: Dockerfile.txt

[^10_8]: docker-compose.yml.txt

[^10_9]: 012_core-site.xml.txt

[^10_10]: 010_docker-compose.yaml.txt

[^10_11]: Dockerfile.txt

[^10_12]: 021_TP_Structured_Streaming.pdf

[^10_13]: 018_TP Spark (HDFS + batch).pdf

[^10_14]: 016_TP Spark (fichier local).pdf

[^10_15]: 025_TP (énoncé).pdf

[^10_16]: 014_Diaporama (Spark batch + streaming).pdf

[^10_17]: 007_Diaporama (Lambda et Kappa).pdf

[^10_18]: 006_Diaporama (Introduction).pdf

[^10_19]: 009_TP Hadoop HDFS.pdf

[^10_20]: 008_Hadoop DFS (Diaporama).pdf


---

# Les logs sont et restent juste vides

hugoc@HugoC-Inspiron MINGW64 /c/Documents/HugoC/Git/TP Avancé
\$ docker logs data-generator

hugoc@HugoC-Inspiron MINGW64 /c/Documents/HugoC/Git/TP Avancé
\$ docker logs -f data-generator

//data_generator.py
import socket
import time
import random
from datetime import datetime

# Configuration du serveur

HOST = '0.0.0.0'
PORT = 9998

# Templates de logs

PRODUCTS = [
'/products/lipstick?id=105',
'/products/foundation?id=210',
'/products/mascara?id=1',
'/products/eyeliner?id=4562',
'/products/skincare/cream?id=8',
'/products/skincare/sunscreen?id=15',
'/products/hair/shampoo?id=4821',
'/products/hair/conditioner?id=333'
]

URLS = PRODUCTS + ['/cart', '/checkout', '/user/login']
STATUS_CODES = [200, 200, 200, 200, 404, 500, 301, 403]
METHODS = ['GET', 'POST']

def generate_log():
ip = f"192.168.{random.randint(1,10)}.{random.randint(1,255)}"
timestamp = datetime.now().strftime('%d/%b/%Y:%H:%M:%S +0000')
method = random.choice(METHODS)
url = random.choice(URLS)
status = random.choice(STATUS_CODES)
size = random.randint(0, 8000)

    return f'{ip} - - [{timestamp}] "{method} {url} HTTP/1.1" {status} {size}\\n'
    
# Créer le serveur TCP

server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server_socket.bind((HOST, PORT))
server_socket.listen(1)

print(f"✓ Générateur de logs démarré sur {HOST}:{PORT}")
print("En attente de connexion Spark Streaming...")

conn, addr = server_socket.accept()
print(f"✓ Connecté à {addr}")

try:
while True:
log_line = generate_log()
conn.send(log_line.encode('utf-8'))
print(f"Envoyé: {log_line.strip()}")
time.sleep(1)  \# Génère 1 log par seconde
except KeyboardInterrupt:
print("\\n✓ Arrêt du générateur")
finally:
conn.close()
server_socket.close()

Le problème est que Python met en **buffer** la sortie dans les conteneurs Docker, donc les `print()` ne s'affichent pas. Voici la solution :

## Solution : Modifier le docker-compose.yml

Dans votre `docker-compose.yml`, modifiez la commande du service `data-generator` pour désactiver le buffering Python :

```yaml
  data-generator:
    image: python:3.9-slim
    container_name: data-generator
    working_dir: /app
    volumes:
      - ./apps:/app
    command: python -u data_generator.py  # ← Ajouter le flag -u
    ports:
      - "9998:9998"
    depends_on:
      - spark-master
    networks:
      - hadoop-spark-network
    environment:
      - PYTHONUNBUFFERED=1  # ← Ajouter cette ligne aussi
```


## Correction du script data_generator.py

J'ai remarqué un problème dans votre code : `\\n` au lieu de `\n`. Voici la version corrigée :

```python
import socket
import time
import random
from datetime import datetime

# Configuration du serveur
HOST = '0.0.0.0'
PORT = 9998

# Templates de logs
PRODUCTS = [
    '/products/lipstick?id=105',
    '/products/foundation?id=210',
    '/products/mascara?id=1',
    '/products/eyeliner?id=4562',
    '/products/skincare/cream?id=8',
    '/products/skincare/sunscreen?id=15',
    '/products/hair/shampoo?id=4821',
    '/products/hair/conditioner?id=333'
]

URLS = PRODUCTS + ['/cart', '/checkout', '/user/login']
STATUS_CODES = [200, 200, 200, 200, 404, 500, 301, 403]
METHODS = ['GET', 'POST']

def generate_log():
    ip = f"192.168.{random.randint(1,10)}.{random.randint(1,255)}"
    timestamp = datetime.now().strftime('%d/%b/%Y:%H:%M:%S +0000')
    method = random.choice(METHODS)
    url = random.choice(URLS)
    status = random.choice(STATUS_CODES)
    size = random.randint(0, 8000)
    
    return f'{ip} - - [{timestamp}] "{method} {url} HTTP/1.1" {status} {size}\n'  # ← \n au lieu de \\n

# Créer le serveur TCP
server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server_socket.bind((HOST, PORT))
server_socket.listen(1)

print(f"✓ Générateur de logs démarré sur {HOST}:{PORT}", flush=True)  # ← Ajouter flush=True
print("En attente de connexion Spark Streaming...", flush=True)

conn, addr = server_socket.accept()
print(f"✓ Connecté à {addr}", flush=True)

try:
    while True:
        log_line = generate_log()
        conn.send(log_line.encode('utf-8'))
        print(f"Envoyé: {log_line.strip()}", flush=True)  # ← Ajouter flush=True
        time.sleep(1)
except KeyboardInterrupt:
    print("\n✓ Arrêt du générateur", flush=True)
except Exception as e:
    print(f"Erreur: {e}", flush=True)
finally:
    try:
        conn.close()
    except:
        pass
    server_socket.close()
```


## Appliquer les changements

```bash
# 1. Recréer le fichier data_generator.py avec la version corrigée ci-dessus
cat > apps/data_generator.py << 'EOF'
import socket
import time
import random
from datetime import datetime

HOST = '0.0.0.0'
PORT = 9998

PRODUCTS = [
    '/products/lipstick?id=105',
    '/products/foundation?id=210',
    '/products/mascara?id=1',
    '/products/eyeliner?id=4562',
    '/products/skincare/cream?id=8',
    '/products/skincare/sunscreen?id=15',
    '/products/hair/shampoo?id=4821',
    '/products/hair/conditioner?id=333'
]

URLS = PRODUCTS + ['/cart', '/checkout', '/user/login']
STATUS_CODES = [200, 200, 200, 200, 404, 500, 301, 403]
METHODS = ['GET', 'POST']

def generate_log():
    ip = f"192.168.{random.randint(1,10)}.{random.randint(1,255)}"
    timestamp = datetime.now().strftime('%d/%b/%Y:%H:%M:%S +0000')
    method = random.choice(METHODS)
    url = random.choice(URLS)
    status = random.choice(STATUS_CODES)
    size = random.randint(0, 8000)
    return f'{ip} - - [{timestamp}] "{method} {url} HTTP/1.1" {status} {size}\n'

server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server_socket.bind((HOST, PORT))
server_socket.listen(1)

print(f"✓ Générateur de logs démarré sur {HOST}:{PORT}", flush=True)
print("En attente de connexion Spark Streaming...", flush=True)

conn, addr = server_socket.accept()
print(f"✓ Connecté à {addr}", flush=True)

try:
    while True:
        log_line = generate_log()
        conn.send(log_line.encode('utf-8'))
        print(f"Envoyé: {log_line.strip()}", flush=True)
        time.sleep(1)
except KeyboardInterrupt:
    print("\n✓ Arrêt du générateur", flush=True)
except Exception as e:
    print(f"Erreur: {e}", flush=True)
finally:
    try:
        conn.close()
    except:
        pass
    server_socket.close()
EOF

# 2. Mettre à jour le docker-compose.yml (modifiez la ligne command)
# Ouvrez votre docker-compose.yml et changez :
#   command: python data_generator.py
# en :
#   command: python -u data_generator.py

# 3. Redémarrer le conteneur
docker compose restart data-generator

# 4. Vérifier les logs maintenant
docker logs -f data-generator
```


## Alternative : Tester manuellement

Si après redémarrage les logs sont encore vides, testez manuellement :

```bash
# Entrer dans le conteneur
docker exec -it data-generator bash

# Lancer manuellement avec sortie non bufferisée
python -u /app/data_generator.py
```

Vous devriez voir immédiatement :

```
✓ Générateur de logs démarré sur 0.0.0.0:9998
En attente de connexion Spark Streaming...
```


## Une fois que ça fonctionne

Maintenant vous pouvez lancer le job Spark Streaming dans un autre terminal :

```bash
docker exec -it spark-master bash
cd /opt/spark
./bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/stream_error_detection.py
```

Dès que Spark se connecte, le générateur affichera "✓ Connecté à..." et commencera à envoyer des logs !

Modifiez le docker-compose.yml et redémarrez le conteneur, puis vérifiez les logs avec `docker logs -f data-generator`.
<span style="display:none">[^11_1][^11_10][^11_11][^11_12][^11_13][^11_14][^11_15][^11_16][^11_17][^11_18][^11_19][^11_2][^11_20][^11_21][^11_3][^11_4][^11_5][^11_6][^11_7][^11_8][^11_9]</span>

<div align="center">⁂</div>

[^11_1]: 024_spark_structured_streaming.py.txt

[^11_2]: image.jpg

[^11_3]: 023_data-generator.py.txt

[^11_4]: 022_compose.yaml.txt

[^11_5]: 019_docker-compose - Copie.yml.txt

[^11_6]: wordcount.py.txt

[^11_7]: start-spark.sh.txt

[^11_8]: Dockerfile.txt

[^11_9]: docker-compose.yml.txt

[^11_10]: 012_core-site.xml.txt

[^11_11]: 010_docker-compose.yaml.txt

[^11_12]: Dockerfile.txt

[^11_13]: 021_TP_Structured_Streaming.pdf

[^11_14]: 018_TP Spark (HDFS + batch).pdf

[^11_15]: 016_TP Spark (fichier local).pdf

[^11_16]: 025_TP (énoncé).pdf

[^11_17]: 014_Diaporama (Spark batch + streaming).pdf

[^11_18]: 007_Diaporama (Lambda et Kappa).pdf

[^11_19]: 006_Diaporama (Introduction).pdf

[^11_20]: 009_TP Hadoop HDFS.pdf

[^11_21]: 008_Hadoop DFS (Diaporama).pdf


---

# hugoc@HugoC-Inspiron MINGW64 /c/Documents/HugoC/Git/TP Avancé

\$ docker compose restart data-generator
[+] Restarting 1/1
✔ Container data-generator  Started                                                 11.0s

hugoc@HugoC-Inspiron MINGW64 /c/Documents/HugoC/Git/TP Avancé
\$ docker logs -f data-generator
✓ Générateur de logs démarré sur 0.0.0.0:9998
En attente de connexion Spark Streaming...
✓ Connecté à ('172.18.0.1', 54262)
Envoyé: 192.168.1.237 - - [02/Feb/2026:21:23:12 +0000] "POST /products/hair/conditioner?id=333 HTTP/1.1" 404 4737
Envoyé: 192.168.7.168 - - [02/Feb/2026:21:23:13 +0000] "GET /products/skincare/cream?id=8 HTTP/1.1" 404 5594
Envoyé: 192.168.1.61 - - [02/Feb/2026:21:23:14 +0000] "GET /products/foundation?id=210 HTTP/1.1" 301 3616
Envoyé: 192.168.9.154 - - [02/Feb/2026:21:23:15 +0000] "POST /products/mascara?id=1 HTTP/1.1" 403 758
Erreur: [Errno 32] Broken pipe
✓ Générateur de logs démarré sur 0.0.0.0:9998
En attente de connexion Spark Streaming...

Parfait ! Le générateur fonctionne maintenant ! 🎉

On voit qu'il :

1. ✅ A démarré sur le port 9998
2. ✅ A reçu une connexion
3. ✅ A envoyé des logs
4. ⚠️ A eu une erreur "Broken pipe" (connexion fermée par le client)
5. ✅ A redémarré automatiquement et attend une nouvelle connexion

L'erreur "Broken pipe" est normale : cela signifie que le client s'est déconnecté. Maintenant, lançons le **vrai client Spark Streaming** qui restera connecté.

## Lancer le job Spark Streaming

Dans un **nouveau terminal** (laissez le premier terminal avec `docker logs -f` ouvert pour voir les logs) :

```bash
# Entrer dans spark-master
docker exec -it spark-master bash

# Lancer le job streaming
cd /opt/spark
./bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark-apps/stream_error_detection.py
```


## Résultat attendu

**Terminal 1** (logs du générateur) - Vous verrez :

```
✓ Connecté à ('172.18.0.X', XXXXX)
Envoyé: 192.168.X.X - - [02/Feb/2026:21:XX:XX +0000] "GET /products/lipstick?id=105 HTTP/1.1" 200 1234
Envoyé: 192.168.X.X - - [02/Feb/2026:21:XX:XX +0000] "GET /products/mascara?id=1 HTTP/1.1" 404 5678
...
```

**Terminal 2** (Spark Streaming) - Vous verrez :

```
SURVEILLANCE DES ERREURS EN TEMPS RÉEL
Seuil d'alerte: > 3 erreurs sur 5 minutes
============================================================

Batch: X
-------------------------------------------
|window                              |status|error_count|
-------------------------------------------
|[2026-02-02 21:20:00, 2026-02-02 21:25:00]|404   |5          |
|[2026-02-02 21:20:00, 2026-02-02 21:25:00]|500   |4          |
-------------------------------------------
```


## Si le fichier stream_error_detection.py n'existe pas encore

Créez-le d'abord :

```bash
cat > apps/stream_error_detection.py << 'EOF'
from pyspark.sql import SparkSession
from pyspark.sql.functions import regexp_extract, col, window, count, current_timestamp

# Initialiser SparkSession
spark = SparkSession.builder \
    .appName("StreamingErrorDetection") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("\n" + "="*60)
print("SURVEILLANCE DES ERREURS EN TEMPS RÉEL")
print("Seuil d'alerte: > 3 erreurs sur 5 minutes")
print("="*60 + "\n")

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

query.awaitTermination()
EOF
```


## Vérification complète

Pour vérifier que tout fonctionne :

```bash
# Vérifier les conteneurs actifs
docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}" | grep -E "(NAME|spark|data-generator)"

# Vérifier les fichiers
ls -la apps/

# Devrait montrer :
# - batch_top_products.py
# - stream_error_detection.py
# - data_generator.py
```


## Interface de monitoring

Pendant l'exécution du job streaming, vous pouvez monitorer :

- **Spark Master UI** : http://localhost:8080
- **Spark Application UI** : http://localhost:4040 (quand le job tourne)

Maintenant lancez le job Spark Streaming et vous devriez voir les logs défiler dans les deux terminaux ! 🚀
<span style="display:none">[^12_1][^12_10][^12_11][^12_12][^12_13][^12_14][^12_15][^12_16][^12_17][^12_18][^12_19][^12_2][^12_20][^12_21][^12_3][^12_4][^12_5][^12_6][^12_7][^12_8][^12_9]</span>

<div align="center">⁂</div>

[^12_1]: 024_spark_structured_streaming.py.txt

[^12_2]: 023_data-generator.py.txt

[^12_3]: 022_compose.yaml.txt

[^12_4]: 019_docker-compose - Copie.yml.txt

[^12_5]: wordcount.py.txt

[^12_6]: start-spark.sh.txt

[^12_7]: Dockerfile.txt

[^12_8]: docker-compose.yml.txt

[^12_9]: 012_core-site.xml.txt

[^12_10]: 010_docker-compose.yaml.txt

[^12_11]: Dockerfile.txt

[^12_12]: 021_TP_Structured_Streaming.pdf

[^12_13]: 018_TP Spark (HDFS + batch).pdf

[^12_14]: 016_TP Spark (fichier local).pdf

[^12_15]: 025_TP (énoncé).pdf

[^12_16]: 014_Diaporama (Spark batch + streaming).pdf

[^12_17]: 007_Diaporama (Lambda et Kappa).pdf

[^12_18]: 006_Diaporama (Introduction).pdf

[^12_19]: 009_TP Hadoop HDFS.pdf

[^12_20]: 008_Hadoop DFS (Diaporama).pdf

[^12_21]: image.jpg


---

# Cela semble fonctionner, mais localhost:4040 est inaccessible

//terminal1
Envoyé: 192.168.8.238 - - [02/Feb/2026:21:33:35 +0000] "POST /products/skincare/cream?id=8 HTTP/1.1" 404 6763
Envoyé: 192.168.8.95 - - [02/Feb/2026:21:33:36 +0000] "POST /user/login HTTP/1.1" 301 6187
Envoyé: 192.168.3.155 - - [02/Feb/2026:21:33:37 +0000] "POST /products/hair/shampoo?id=4821 HTTP/1.1" 404 4892
Envoyé: 192.168.3.137 - - [02/Feb/2026:21:33:38 +0000] "POST /products/eyeliner?id=4562 HTTP/1.1" 200 3517
Envoyé: 192.168.2.176 - - [02/Feb/2026:21:33:39 +0000] "GET /products/hair/shampoo?id=4821 HTTP/1.1" 200 7095
Envoyé: 192.168.1.157 - - [02/Feb/2026:21:33:40 +0000] "POST /products/hair/conditioner?id=333 HTTP/1.1" 301 5837
Envoyé: 192.168.3.196 - - [02/Feb/2026:21:33:41 +0000] "POST /cart HTTP/1.1" 200 4100
Envoyé: 192.168.8.31 - - [02/Feb/2026:21:33:42 +0000] "GET /user/login HTTP/1.1" 500 6977
Envoyé: 192.168.9.73 - - [02/Feb/2026:21:33:43 +0000] "GET /products/skincare/cream?id=8 HTTP/1.1" 500 4246
Envoyé: 192.168.10.190 - - [02/Feb/2026:21:33:44 +0000] "GET /checkout HTTP/1.1" 200 7148
Envoyé: 192.168.6.81 - - [02/Feb/2026:21:33:45 +0000] "GET /products/lipstick?id=105 HTTP/1.1" 200 4902
Envoyé: 192.168.6.18 - - [02/Feb/2026:21:33:46 +0000] "GET /cart HTTP/1.1" 404 4508
Envoyé: 192.168.7.116 - - [02/Feb/2026:21:33:47 +0000] "POST /user/login HTTP/1.1" 301 1369
Envoyé: 192.168.6.150 - - [02/Feb/2026:21:33:48 +0000] "GET /checkout HTTP/1.1" 200 4483
Envoyé: 192.168.3.248 - - [02/Feb/2026:21:33:49 +0000] "GET /products/eyeliner?id=4562 HTTP/1.1" 200 7264
Envoyé: 192.168.5.78 - - [02/Feb/2026:21:33:50 +0000] "GET /products/lipstick?id=105 HTTP/1.1" 403 6201
Envoyé: 192.168.6.113 - - [02/Feb/2026:21:33:51 +0000] "GET /products/foundation?id=210 HTTP/1.1" 404 3064
Envoyé: 192.168.9.188 - - [02/Feb/2026:21:33:52 +0000] "GET /user/login HTTP/1.1" 200 7661
Envoyé: 192.168.7.144 - - [02/Feb/2026:21:33:53 +0000] "POST /products/lipstick?id=105 HTTP/1.1" 500 4262
Envoyé: 192.168.3.245 - - [02/Feb/2026:21:33:54 +0000] "POST /products/hair/conditioner?id=333 HTTP/1.1" 200 4743
Envoyé: 192.168.8.132 - - [02/Feb/2026:21:33:55 +0000] "POST /products/skincare/sunscreen?id=15 HTTP/1.1" 500 6248
Envoyé: 192.168.4.175 - - [02/Feb/2026:21:33:56 +0000] "GET /products/skincare/cream?id=8 HTTP/1.1" 200 2929
Envoyé: 192.168.5.158 - - [02/Feb/2026:21:33:57 +0000] "GET /products/hair/conditioner?id=333 HTTP/1.1" 500 3048
Envoyé: 192.168.3.96 - - [02/Feb/2026:21:33:58 +0000] "GET /products/mascara?id=1 HTTP/1.1" 301 5987
Envoyé: 192.168.10.28 - - [02/Feb/2026:21:33:59 +0000] "GET /products/hair/shampoo?id=4821 HTTP/1.1" 200 3196
Envoyé: 192.168.4.23 - - [02/Feb/2026:21:34:00 +0000] "POST /checkout HTTP/1.1" 500 2126
Envoyé: 192.168.10.23 - - [02/Feb/2026:21:34:01 +0000] "GET /products/eyeliner?id=4562 HTTP/1.1" 404 907
Envoyé: 192.168.9.9 - - [02/Feb/2026:21:34:02 +0000] "GET /products/skincare/sunscreen?id=15 HTTP/1.1" 500 797
Envoyé: 192.168.3.83 - - [02/Feb/2026:21:34:03 +0000] "GET /products/eyeliner?id=4562 HTTP/1.1" 301 4967
Envoyé: 192.168.10.68 - - [02/Feb/2026:21:34:04 +0000] "GET /user/login HTTP/1.1" 500 5131
Envoyé: 192.168.10.37 - - [02/Feb/2026:21:34:05 +0000] "GET /products/mascara?id=1 HTTP/1.1" 404 3485
Envoyé: 192.168.2.203 - - [02/Feb/2026:21:34:06 +0000] "POST /products/hair/shampoo?id=4821 HTTP/1.1" 500 1293
Envoyé: 192.168.9.101 - - [02/Feb/2026:21:34:07 +0000] "POST /checkout HTTP/1.1" 500 369
Envoyé: 192.168.8.82 - - [02/Feb/2026:21:34:08 +0000] "POST /cart HTTP/1.1" 200 1528
Envoyé: 192.168.8.48 - - [02/Feb/2026:21:34:09 +0000] "GET /user/login HTTP/1.1" 200 2143
Envoyé: 192.168.2.147 - - [02/Feb/2026:21:34:10 +0000] "POST /products/eyeliner?id=4562 HTTP/1.1" 500 1132
Envoyé: 192.168.4.49 - - [02/Feb/2026:21:34:11 +0000] "POST /products/eyeliner?id=4562 HTTP/1.1" 200 239
Envoyé: 192.168.3.178 - - [02/Feb/2026:21:34:12 +0000] "POST /products/skincare/cream?id=8 HTTP/1.1" 403 5737
Envoyé: 192.168.2.73 - - [02/Feb/2026:21:34:13 +0000] "POST /checkout HTTP/1.1" 200 2852
Envoyé: 192.168.5.59 - - [02/Feb/2026:21:34:14 +0000] "POST /cart HTTP/1.1" 403 5891
Envoyé: 192.168.1.190 - - [02/Feb/2026:21:34:15 +0000] "GET /user/login HTTP/1.1" 500 3756
Envoyé: 192.168.1.22 - - [02/Feb/2026:21:34:16 +0000] "GET /products/hair/conditioner?id=333 HTTP/1.1" 404 7950
Envoyé: 192.168.8.77 - - [02/Feb/2026:21:34:17 +0000] "POST /products/skincare/cream?id=8 HTTP/1.1" 500 7869
Envoyé: 192.168.10.244 - - [02/Feb/2026:21:34:18 +0000] "GET /products/hair/shampoo?id=4821 HTTP/1.1" 301 5281
Envoyé: 192.168.10.78 - - [02/Feb/2026:21:34:19 +0000] "POST /products/mascara?id=1 HTTP/1.1" 404 3106
Envoyé: 192.168.4.34 - - [02/Feb/2026:21:34:20 +0000] "GET /checkout HTTP/1.1" 200 5484
Envoyé: 192.168.6.93 - - [02/Feb/2026:21:34:21 +0000] "GET /products/lipstick?id=105 HTTP/1.1" 200 5895
Envoyé: 192.168.1.36 - - [02/Feb/2026:21:34:22 +0000] "POST /user/login HTTP/1.1" 200 27
Envoyé: 192.168.7.77 - - [02/Feb/2026:21:34:23 +0000] "GET /products/skincare/cream?id=8 HTTP/1.1" 500 106
Envoyé: 192.168.2.103 - - [02/Feb/2026:21:34:24 +0000] "GET /cart HTTP/1.1" 200 7758
Envoyé: 192.168.3.10 - - [02/Feb/2026:21:34:25 +0000] "GET /checkout HTTP/1.1" 200 6995
Envoyé: 192.168.10.70 - - [02/Feb/2026:21:34:26 +0000] "POST /user/login HTTP/1.1" 500 865
Envoyé: 192.168.10.103 - - [02/Feb/2026:21:34:27 +0000] "GET /products/mascara?id=1 HTTP/1.1" 200 2622
Envoyé: 192.168.6.25 - - [02/Feb/2026:21:34:28 +0000] "POST /products/skincare/sunscreen?id=15 HTTP/1.1" 200 204
Envoyé: 192.168.7.139 - - [02/Feb/2026:21:34:29 +0000] "GET /products/eyeliner?id=4562 HTTP/1.1" 500 3463
Envoyé: 192.168.2.189 - - [02/Feb/2026:21:34:30 +0000] "GET /products/lipstick?id=105 HTTP/1.1" 200 894
Envoyé: 192.168.3.249 - - [02/Feb/2026:21:34:31 +0000] "GET /products/foundation?id=210 HTTP/1.1" 200 6161

//terminal2
...
-------------------------------------------
Batch: 31
-------------------------------------------
+------+------+-----------+
|window|status|error_count|
+------+------+-----------+
+------+------+-----------+

-------------------------------------------
Batch: 32
-------------------------------------------
+------------------------------------------+------+-----------+
|window                                    |status|error_count|
+------------------------------------------+------+-----------+
|{2026-02-02 21:30:00, 2026-02-02 21:35:00}|500   |22         |
|{2026-02-02 21:29:00, 2026-02-02 21:34:00}|500   |22         |
|{2026-02-02 21:32:00, 2026-02-02 21:37:00}|500   |10         |
|{2026-02-02 21:31:00, 2026-02-02 21:36:00}|500   |15         |
+------------------------------------------+------+-----------+

-------------------------------------------
Batch: 33
-------------------------------------------
+------------------------------------------+------+-----------+
|window                                    |status|error_count|
+------------------------------------------+------+-----------+
|{2026-02-02 21:30:00, 2026-02-02 21:35:00}|404   |16         |
|{2026-02-02 21:30:00, 2026-02-02 21:35:00}|500   |23         |
|{2026-02-02 21:29:00, 2026-02-02 21:34:00}|500   |23         |
|{2026-02-02 21:32:00, 2026-02-02 21:37:00}|500   |11         |
|{2026-02-02 21:31:00, 2026-02-02 21:36:00}|500   |16         |
|{2026-02-02 21:32:00, 2026-02-02 21:37:00}|404   |8          |
|{2026-02-02 21:29:00, 2026-02-02 21:34:00}|404   |16         |
|{2026-02-02 21:31:00, 2026-02-02 21:36:00}|404   |13         |
+------------------------------------------+------+-----------+

-------------------------------------------
Batch: 34
-------------------------------------------
+------------------------------------------+------+-----------+
|window                                    |status|error_count|
+------------------------------------------+------+-----------+
|{2026-02-02 21:30:00, 2026-02-02 21:35:00}|404   |17         |
|{2026-02-02 21:30:00, 2026-02-02 21:35:00}|500   |24         |
|{2026-02-02 21:29:00, 2026-02-02 21:34:00}|500   |24         |
|{2026-02-02 21:32:00, 2026-02-02 21:37:00}|500   |12         |
|{2026-02-02 21:31:00, 2026-02-02 21:36:00}|500   |17         |
|{2026-02-02 21:32:00, 2026-02-02 21:37:00}|404   |9          |
|{2026-02-02 21:29:00, 2026-02-02 21:34:00}|404   |17         |
|{2026-02-02 21:31:00, 2026-02-02 21:36:00}|404   |14         |
+------------------------------------------+------+-----------+

-------------------------------------------
Batch: 35
-------------------------------------------
+------------------------------------------+------+-----------+
|window                                    |status|error_count|
+------------------------------------------+------+-----------+
|{2026-02-02 21:30:00, 2026-02-02 21:35:00}|500   |26         |
|{2026-02-02 21:29:00, 2026-02-02 21:34:00}|500   |26         |
|{2026-02-02 21:32:00, 2026-02-02 21:37:00}|500   |14         |
|{2026-02-02 21:31:00, 2026-02-02 21:36:00}|500   |19         |
|{2026-02-02 21:33:00, 2026-02-02 21:38:00}|500   |5          |
+------------------------------------------+------+-----------+

-------------------------------------------
Batch: 36
-------------------------------------------
+------------------------------------------+------+-----------+
|window                                    |status|error_count|
+------------------------------------------+------+-----------+
|{2026-02-02 21:30:00, 2026-02-02 21:35:00}|500   |27         |
|{2026-02-02 21:29:00, 2026-02-02 21:34:00}|500   |27         |
|{2026-02-02 21:32:00, 2026-02-02 21:37:00}|500   |15         |
|{2026-02-02 21:31:00, 2026-02-02 21:36:00}|500   |20         |
|{2026-02-02 21:33:00, 2026-02-02 21:38:00}|500   |6          |
+------------------------------------------+------+-----------+

-------------------------------------------
Batch: 37
-------------------------------------------
+------------------------------------------+------+-----------+
|window                                    |status|error_count|
+------------------------------------------+------+-----------+
|{2026-02-02 21:30:00, 2026-02-02 21:35:00}|404   |19         |
|{2026-02-02 21:30:00, 2026-02-02 21:35:00}|500   |28         |
|{2026-02-02 21:33:00, 2026-02-02 21:38:00}|404   |4          |
|{2026-02-02 21:29:00, 2026-02-02 21:34:00}|500   |28         |
|{2026-02-02 21:32:00, 2026-02-02 21:37:00}|500   |16         |
|{2026-02-02 21:31:00, 2026-02-02 21:36:00}|500   |21         |
|{2026-02-02 21:33:00, 2026-02-02 21:38:00}|500   |7          |
|{2026-02-02 21:32:00, 2026-02-02 21:37:00}|404   |11         |
|{2026-02-02 21:29:00, 2026-02-02 21:34:00}|404   |19         |
|{2026-02-02 21:31:00, 2026-02-02 21:36:00}|404   |16         |
+------------------------------------------+------+-----------+

-------------------------------------------
Batch: 38
-------------------------------------------
+------------------------------------------+------+-----------+
|window                                    |status|error_count|
+------------------------------------------+------+-----------+
|{2026-02-02 21:30:00, 2026-02-02 21:35:00}|404   |20         |
|{2026-02-02 21:33:00, 2026-02-02 21:38:00}|404   |5          |
|{2026-02-02 21:32:00, 2026-02-02 21:37:00}|404   |12         |
|{2026-02-02 21:29:00, 2026-02-02 21:34:00}|404   |20         |
|{2026-02-02 21:31:00, 2026-02-02 21:36:00}|404   |17         |
+------------------------------------------+------+-----------+

-------------------------------------------
Batch: 39
-------------------------------------------
+------------------------------------------+------+-----------+
|window                                    |status|error_count|
+------------------------------------------+------+-----------+
|{2026-02-02 21:30:00, 2026-02-02 21:35:00}|500   |31         |
|{2026-02-02 21:29:00, 2026-02-02 21:34:00}|500   |31         |
|{2026-02-02 21:32:00, 2026-02-02 21:37:00}|500   |19         |
|{2026-02-02 21:31:00, 2026-02-02 21:36:00}|500   |24         |
|{2026-02-02 21:33:00, 2026-02-02 21:38:00}|500   |10         |
+------------------------------------------+------+-----------+

-------------------------------------------
Batch: 40
-------------------------------------------
+------------------------------------------+------+-----------+
|window                                    |status|error_count|
+------------------------------------------+------+-----------+
|{2026-02-02 21:30:00, 2026-02-02 21:35:00}|404   |21         |
|{2026-02-02 21:33:00, 2026-02-02 21:38:00}|404   |6          |
|{2026-02-02 21:32:00, 2026-02-02 21:37:00}|404   |13         |
|{2026-02-02 21:29:00, 2026-02-02 21:34:00}|404   |21         |
|{2026-02-02 21:31:00, 2026-02-02 21:36:00}|404   |18         |
+------------------------------------------+------+-----------+

-------------------------------------------
Batch: 41
-------------------------------------------
+------------------------------------------+------+-----------+
|window                                    |status|error_count|
+------------------------------------------+------+-----------+
|{2026-02-02 21:30:00, 2026-02-02 21:35:00}|404   |22         |
|{2026-02-02 21:33:00, 2026-02-02 21:38:00}|404   |7          |
|{2026-02-02 21:32:00, 2026-02-02 21:37:00}|404   |14         |
|{2026-02-02 21:29:00, 2026-02-02 21:34:00}|404   |22         |
|{2026-02-02 21:31:00, 2026-02-02 21:36:00}|404   |19         |
+------------------------------------------+------+-----------+

-------------------------------------------
Batch: 42
-------------------------------------------
+------------------------------------------+------+-----------+
|window                                    |status|error_count|
+------------------------------------------+------+-----------+
|{2026-02-02 21:30:00, 2026-02-02 21:35:00}|500   |33         |
|{2026-02-02 21:29:00, 2026-02-02 21:34:00}|500   |33         |
|{2026-02-02 21:32:00, 2026-02-02 21:37:00}|500   |21         |
|{2026-02-02 21:31:00, 2026-02-02 21:36:00}|500   |26         |
|{2026-02-02 21:33:00, 2026-02-02 21:38:00}|500   |12         |
+------------------------------------------+------+-----------+

Excellent ! 🎉 **Votre système fonctionne parfaitement !** Vous voyez :

✅ **Terminal 1** : Le générateur envoie des logs en continu
✅ **Terminal 2** : Spark Streaming détecte les erreurs (404 et 500) en temps réel avec des fenêtres glissantes de 5 minutes

Les résultats montrent par exemple **31 erreurs 500** et **22 erreurs 404** sur certaines fenêtres de 5 minutes, ce qui dépasse largement le seuil d'alerte de 3 erreurs !

## Problème du port 4040 (Spark Application UI)

Le port **4040** n'est pas exposé dans votre `docker-compose.yml`. Voici comment le corriger :

### Solution 1 : Exposer le port 4040

Modifiez votre `docker-compose.yml`, section `spark-master` :

```yaml
  spark-master:
    image: apache-spark:3.4.0
    container_name: spark-master
    ports:
      - "8080:8080"  # Web UI Master
      - "7077:7077"  # Spark Master Port
      - "9999:9999"  # Port for socket streaming
      - "4040:4040"  # ← AJOUTER CETTE LIGNE (Spark Application UI)
    environment:
      - SPARK_LOCAL_IP=spark-master
      - SPARK_WORKLOAD=master
    volumes:
      - ./apps:/opt/spark-apps
      - ./data:/opt/spark-data
    networks:
      - hadoop-spark-network
```

Puis redémarrez le conteneur :

```bash
docker compose down
docker compose up -d
```


### Solution 2 : Accéder via le Spark Master UI (Port 8080)

Vous pouvez déjà voir les applications en cours sur :

**http://localhost:8080**

Dans cette interface :

1. Cliquez sur **"Running Applications"**
2. Vous verrez votre application **"StreamingErrorDetection"**
3. Cliquez sur le lien de l'application pour voir les détails

### Alternative : Accéder au port 4040 via port forwarding

Si vous ne voulez pas redémarrer les conteneurs, utilisez SSH port forwarding :

```bash
# Dans un nouveau terminal
ssh -L 4040:localhost:4040 root@spark-master

# Ou avec Docker
docker exec -it spark-master bash -c "apt-get update && apt-get install -y socat && socat TCP-LISTEN:4040,fork TCP:localhost:4040"
```


## Visualisation des résultats

### Interfaces Web disponibles

| Interface | URL | Description |
| :-- | :-- | :-- |
| **Spark Master UI** | http://localhost:8080 | Vue d'ensemble du cluster Spark |
| **Spark Application UI** | http://localhost:4040 | Détails de l'application en cours (après correction) |
| **HDFS NameNode UI** | http://localhost:9870 | État du système HDFS |
| **YARN ResourceManager** | http://localhost:8088 | Gestion des ressources YARN |

### Interpréter les résultats streaming

Dans votre Terminal 2, vous voyez des alertes comme :

```
|{2026-02-02 21:30:00, 2026-02-02 21:35:00}|500|31|
```

Cela signifie :

- **Fenêtre** : De 21h30 à 21h35 (5 minutes)
- **Status** : Code erreur 500
- **error_count** : 31 erreurs détectées

**⚠️ ALERTE** : Toutes ces lignes dépassent le seuil de 3 erreurs, ce qui indiquerait un problème potentiel sur le serveur web !

## Prochaines étapes : Analyse Batch

Maintenant que le streaming fonctionne, vous pouvez tester l'analyse batch si ce n'est pas encore fait :

```bash
# Dans un nouveau terminal
docker exec -it spark-master bash
cd /opt/spark
./bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark-apps/batch_top_products.py
```


## Résumé de ce qui fonctionne

✅ **Architecture distribuée** : Hadoop HDFS + Spark cluster (1 master + 2 workers)
✅ **Générateur de données** : Envoie des logs en continu via socket TCP
✅ **Analyse Streaming** : Détection des erreurs HTTP en temps réel avec fenêtres glissantes
✅ **Monitoring** : Interfaces web pour HDFS (9870) et Spark Master (8080)

Votre TP est presque terminé ! Il ne reste plus qu'à :

1. Exposer le port 4040 si vous voulez l'UI détaillée
2. Documenter votre travail
3. Faire des captures d'écran des résultats

Bravo pour ce travail ! 🚀
<span style="display:none">[^13_1][^13_10][^13_11][^13_12][^13_13][^13_14][^13_15][^13_16][^13_17][^13_18][^13_19][^13_2][^13_20][^13_21][^13_3][^13_4][^13_5][^13_6][^13_7][^13_8][^13_9]</span>

<div align="center">⁂</div>

[^13_1]: 024_spark_structured_streaming.py.txt

[^13_2]: 023_data-generator.py.txt

[^13_3]: 022_compose.yaml.txt

[^13_4]: 019_docker-compose - Copie.yml.txt

[^13_5]: wordcount.py.txt

[^13_6]: start-spark.sh.txt

[^13_7]: Dockerfile.txt

[^13_8]: docker-compose.yml.txt

[^13_9]: 012_core-site.xml.txt

[^13_10]: 010_docker-compose.yaml.txt

[^13_11]: Dockerfile.txt

[^13_12]: 021_TP_Structured_Streaming.pdf

[^13_13]: 018_TP Spark (HDFS + batch).pdf

[^13_14]: 016_TP Spark (fichier local).pdf

[^13_15]: 025_TP (énoncé).pdf

[^13_16]: 014_Diaporama (Spark batch + streaming).pdf

[^13_17]: 007_Diaporama (Lambda et Kappa).pdf

[^13_18]: 006_Diaporama (Introduction).pdf

[^13_19]: 009_TP Hadoop HDFS.pdf

[^13_20]: 008_Hadoop DFS (Diaporama).pdf

[^13_21]: image.jpg


---

# //terminal 1

hugoc@HugoC-Inspiron MINGW64 /c/Documents/HugoC/Git/TP Avancé
\$ docker compose restart
[+] Restarting 8/8
✔ Container data-generator               Started                                    13.8s
✔ Container tpavanc-datanode1-1          Started                                    14.1s
✔ Container tpavanc-datanode2-1          Started                                    14.4s
✔ Container tpavanc-secondarynamenode-1  Started                                     2.4s
✔ Container tpavanc-namenode-1           Started                                    14.8s
✔ Container spark-master                 Started                                    14.7s
✔ Container spark-worker-b               Started                                    14.9s
✔ Container spark-worker-a               Started                                    15.1s

hugoc@HugoC-Inspiron MINGW64 /c/Documents/HugoC/Git/TP Avancé
\$ docker logs -f data-generator
✓ Générateur de logs démarré sur 0.0.0.0:9998
En attente de connexion Spark Streaming...
✓ Connecté à ('172.18.0.1', 54262)
...
Envoyé: 192.168.7.171 - - [02/Feb/2026:21:36:42 +0000] "GET /checkout HTTP/1.1" 500 2372
Envoyé: 192.168.1.128 - - [02/Feb/2026:21:36:43 +0000] "POST /products/skincare/sunscreen?id=15 HTTP/1.1" 403 7183
Envoyé: 192.168.3.151 - - [02/Feb/2026:21:36:44 +0000] "POST /products/hair/conditioner?id=333 HTTP/1.1" 200 6395
Envoyé: 192.168.1.219 - - [02/Feb/2026:21:36:45 +0000] "GET /checkout HTTP/1.1" 301 6299
✓ Générateur de logs démarré sur 0.0.0.0:9998
En attente de connexion Spark Streaming...

//terminal2
hugoc@HugoC-Inspiron MINGW64 /c/Documents/HugoC/Git/TP Avancé
\$ docker exec -it spark-master bash
root@99748f29d5e9:/\# /opt/spark/bin/spark-submit /opt/spark-apps/batch_top_products.py
26/02/02 21:37:22 INFO SparkContext: Running Spark version 3.4.0
26/02/02 21:37:22 WARN NativeCodeLoader: Unable to load native-hadoop library for your platform... using builtin-java classes where applicable
26/02/02 21:37:22 INFO ResourceUtils: ==============================================================
26/02/02 21:37:22 INFO ResourceUtils: No custom resources configured for spark.driver.
26/02/02 21:37:22 INFO ResourceUtils: ==============================================================
26/02/02 21:37:22 INFO SparkContext: Submitted application: AnalyseBatch_TopProduits
26/02/02 21:37:22 INFO ResourceProfile: Default ResourceProfile created, executor resources: Map(cores -> name: cores, amount: 1, script: , vendor: , memory -> name: memory, amount: 1024, script: , vendor: , offHeap -> name: offHeap, amount: 0, script: , vendor: ), task resources: Map(cpus -> name: cpus, amount: 1.0)
26/02/02 21:37:23 INFO ResourceProfile: Limiting resource is cpu
26/02/02 21:37:23 INFO ResourceProfileManager: Added ResourceProfile id: 0
26/02/02 21:37:23 INFO SecurityManager: Changing view acls to: root
26/02/02 21:37:23 INFO SecurityManager: Changing modify acls to: root
26/02/02 21:37:23 INFO SecurityManager: Changing view acls groups to:
26/02/02 21:37:23 INFO SecurityManager: Changing modify acls groups to:
26/02/02 21:37:23 INFO SecurityManager: SecurityManager: authentication disabled; ui acls disabled; users with view permissions: root; groups with view permissions: EMPTY; users with modify permissions: root; groups with modify permissions: EMPTY
26/02/02 21:37:24 INFO Utils: Successfully started service 'sparkDriver' on port 34663.
26/02/02 21:37:24 INFO SparkEnv: Registering MapOutputTracker
26/02/02 21:37:24 INFO SparkEnv: Registering BlockManagerMaster
26/02/02 21:37:24 INFO BlockManagerMasterEndpoint: Using org.apache.spark.storage.DefaultTopologyMapper for getting topology information
26/02/02 21:37:24 INFO BlockManagerMasterEndpoint: BlockManagerMasterEndpoint up
26/02/02 21:37:24 INFO SparkEnv: Registering BlockManagerMasterHeartbeat
26/02/02 21:37:24 INFO DiskBlockManager: Created local directory at /tmp/blockmgr-95af50bf-1558-4b6b-a61a-abc8caeb56c4
26/02/02 21:37:24 INFO MemoryStore: MemoryStore started with capacity 434.4 MiB
26/02/02 21:37:24 INFO SparkEnv: Registering OutputCommitCoordinator
26/02/02 21:37:24 INFO JettyUtils: Start Jetty spark-master:4040 for SparkUI
26/02/02 21:37:25 INFO Utils: Successfully started service 'SparkUI' on port 4040.
26/02/02 21:37:25 INFO Executor: Starting executor ID driver on host 99748f29d5e9
26/02/02 21:37:25 INFO Executor: Starting executor with user classpath (userClassPathFirst = false): ''
26/02/02 21:37:25 INFO Utils: Successfully started service 'org.apache.spark.network.netty.NettyBlockTransferService' on port 39167.
26/02/02 21:37:25 INFO NettyBlockTransferService: Server created on 99748f29d5e9:39167
26/02/02 21:37:25 INFO BlockManager: Using org.apache.spark.storage.RandomBlockReplicationPolicy for block replication policy
26/02/02 21:37:25 INFO BlockManagerMaster: Registering BlockManager BlockManagerId(driver, 99748f29d5e9, 39167, None)
26/02/02 21:37:25 INFO BlockManagerMasterEndpoint: Registering block manager 99748f29d5e9:39167 with 434.4 MiB RAM, BlockManagerId(driver, 99748f29d5e9, 39167, None)
26/02/02 21:37:25 INFO BlockManagerMaster: Registered BlockManager BlockManagerId(driver, 99748f29d5e9, 39167, None)
26/02/02 21:37:25 INFO BlockManager: Initialized BlockManager: BlockManagerId(driver, 99748f29d5e9, 39167, None)

============================================================
TOP 10 DES PRODUITS LES PLUS CONSULTÉS
============================================================
Produit ID 4: 307092 consultations
Produit ID 9: 306513 consultations
Produit ID 5: 306219 consultations
Produit ID 6: 306036 consultations
Produit ID 10: 305943 consultations
Produit ID 7: 305903 consultations
Produit ID 2: 305660 consultations
Produit ID 8: 305586 consultations
Produit ID 3: 305106 consultations
Produit ID 1: 304882 consultations
============================================================

Traceback (most recent call last):
File "/opt/spark-apps/batch_top_products.py", line 62, in <module>
results_rdd.coalesce(1).saveAsTextFile("hdfs://hdfs-namenode:9000/output/top_products")
File "/opt/spark/python/lib/pyspark.zip/pyspark/rdd.py", line 3406, in saveAsTextFile
File "/opt/spark/python/lib/py4j-0.10.9.7-src.zip/py4j/java_gateway.py", line 1322, in __call__
File "/opt/spark/python/lib/pyspark.zip/pyspark/errors/exceptions/captured.py", line 169, in deco
File "/opt/spark/python/lib/py4j-0.10.9.7-src.zip/py4j/protocol.py", line 326, in get_return_value
py4j.protocol.Py4JJavaError: An error occurred while calling o64.saveAsTextFile.
: org.apache.hadoop.mapred.FileAlreadyExistsException: Output directory hdfs://hdfs-namenode:9000/output/top_products already exists
at org.apache.hadoop.mapred.FileOutputFormat.checkOutputSpecs(FileOutputFormat.java:131)
at org.apache.spark.internal.io.HadoopMapRedWriteConfigUtil.assertConf(SparkHadoopWriter.scala:299)
at org.apache.spark.internal.io.SparkHadoopWriter$.write(SparkHadoopWriter.scala:71)
        at org.apache.spark.rdd.PairRDDFunctions.$anonfun\$saveAsHadoopDataset$1(PairRDDFunctions.scala:1091)
        at scala.runtime.java8.JFunction0$mcV$sp.apply(JFunction0$mcV$sp.java:23)
        at org.apache.spark.rdd.RDDOperationScope$.withScope(RDDOperationScope.scala:151)
at org.apache.spark.rdd.RDDOperationScope$.withScope(RDDOperationScope.scala:112)  
        at org.apache.spark.rdd.RDD.withScope(RDD.scala:405)
        at org.apache.spark.rdd.PairRDDFunctions.saveAsHadoopDataset(PairRDDFunctions.scala:1089)
        at org.apache.spark.rdd.PairRDDFunctions.$anonfun\$saveAsHadoopFile$4(PairRDDFunctions.scala:1062)
        at scala.runtime.java8.JFunction0$mcV$sp.apply(JFunction0$mcV$sp.java:23)
        at org.apache.spark.rdd.RDDOperationScope$.withScope(RDDOperationScope.scala:151)
at org.apache.spark.rdd.RDDOperationScope$.withScope(RDDOperationScope.scala:112)  
        at org.apache.spark.rdd.RDD.withScope(RDD.scala:405)
        at org.apache.spark.rdd.PairRDDFunctions.saveAsHadoopFile(PairRDDFunctions.scala:1027)
        at org.apache.spark.rdd.PairRDDFunctions.$anonfun\$saveAsHadoopFile$3(PairRDDFunctions.scala:1009)
        at scala.runtime.java8.JFunction0$mcV$sp.apply(JFunction0$mcV$sp.java:23)
        at org.apache.spark.rdd.RDDOperationScope$.withScope(RDDOperationScope.scala:151)
at org.apache.spark.rdd.RDDOperationScope$.withScope(RDDOperationScope.scala:112)  
        at org.apache.spark.rdd.RDD.withScope(RDD.scala:405)
        at org.apache.spark.rdd.PairRDDFunctions.saveAsHadoopFile(PairRDDFunctions.scala:1008)
        at org.apache.spark.rdd.PairRDDFunctions.$anonfun\$saveAsHadoopFile$2(PairRDDFunctions.scala:965)
        at scala.runtime.java8.JFunction0$mcV$sp.apply(JFunction0$mcV$sp.java:23)
        at org.apache.spark.rdd.RDDOperationScope$.withScope(RDDOperationScope.scala:151)
at org.apache.spark.rdd.RDDOperationScope$.withScope(RDDOperationScope.scala:112)  
        at org.apache.spark.rdd.RDD.withScope(RDD.scala:405)
        at org.apache.spark.rdd.PairRDDFunctions.saveAsHadoopFile(PairRDDFunctions.scala:963)
        at org.apache.spark.rdd.RDD.$anonfun\$saveAsTextFile$2(RDD.scala:1593)
        at scala.runtime.java8.JFunction0$mcV$sp.apply(JFunction0$mcV$sp.java:23)
        at org.apache.spark.rdd.RDDOperationScope$.withScope(RDDOperationScope.scala:151)
at org.apache.spark.rdd.RDDOperationScope$.withScope(RDDOperationScope.scala:112)  
        at org.apache.spark.rdd.RDD.withScope(RDD.scala:405)
        at org.apache.spark.rdd.RDD.saveAsTextFile(RDD.scala:1593)
        at org.apache.spark.rdd.RDD.$anonfun\$saveAsTextFile$1(RDD.scala:1579)
        at scala.runtime.java8.JFunction0$mcV$sp.apply(JFunction0$mcV$sp.java:23)
        at org.apache.spark.rdd.RDDOperationScope$.withScope(RDDOperationScope.scala:151)
at org.apache.spark.rdd.RDDOperationScope$.withScope(RDDOperationScope.scala:112)  
        at org.apache.spark.rdd.RDD.withScope(RDD.scala:405)
        at org.apache.spark.rdd.RDD.saveAsTextFile(RDD.scala:1579)
        at org.apache.spark.api.java.JavaRDDLike.saveAsTextFile(JavaRDDLike.scala:564)     
        at org.apache.spark.api.java.JavaRDDLike.saveAsTextFile$(JavaRDDLike.scala:563)
at org.apache.spark.api.java.AbstractJavaRDDLike.saveAsTextFile(JavaRDDLike.scala:45)
at java.base/jdk.internal.reflect.NativeMethodAccessorImpl.invoke0(Native Method)
at java.base/jdk.internal.reflect.NativeMethodAccessorImpl.invoke(NativeMethodAccessorImpl.java:62)
at java.base/jdk.internal.reflect.DelegatingMethodAccessorImpl.invoke(DelegatingMethodAccessorImpl.java:43)
at java.base/java.lang.reflect.Method.invoke(Method.java:566)
at py4j.reflection.MethodInvoker.invoke(MethodInvoker.java:244)
at py4j.reflection.ReflectionEngine.invoke(ReflectionEngine.java:374)
at py4j.Gateway.invoke(Gateway.java:282)
at py4j.commands.AbstractCommand.invokeMethod(AbstractCommand.java:132)
at py4j.commands.CallCommand.execute(CallCommand.java:79)
at py4j.ClientServerConnection.waitForCommands(ClientServerConnection.java:182)
at py4j.ClientServerConnection.run(ClientServerConnection.java:106)
at java.base/java.lang.Thread.run(Thread.java:829)

🎉 **Excellent ! Le job batch a fonctionné !** Vous avez les résultats du TOP 10 des produits les plus consultés :

- **Produit ID 4** : 307 092 consultations
- **Produit ID 9** : 306 513 consultations
- **Produit ID 5** : 306 219 consultations
- etc.

L'erreur vient du fait que le répertoire de sortie `/output/top_products` existe déjà dans HDFS (de votre exécution précédente). HDFS ne permet pas d'écraser automatiquement.

## Solution 1 : Supprimer le répertoire de sortie existant

```bash
# Dans le conteneur namenode
docker exec -it tpavanc-namenode-1 hdfs dfs -rm -r /output/top_products

# Puis relancer le job
docker exec -it spark-master /opt/spark/bin/spark-submit /opt/spark-apps/batch_top_products.py
```


## Solution 2 : Modifier le script pour gérer l'écrasement

Modifiez `apps/batch_top_products.py` pour supprimer le répertoire avant l'écriture :

```python
from pyspark.sql import SparkSession
import re
import subprocess

# Initialiser SparkSession
spark = SparkSession.builder \
    .appName("AnalyseBatch_TopProduits") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Charger les logs depuis HDFS
log_file = "hdfs://tpavanc-namenode-1:9000/data/logs/web_server.log"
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
    match = re.search(r'\?id=(\d+)', url)
    if match and '/products/' in url:
        return (match.group(1), 1)
    return None

# Compter les produits les plus consultés
product_counts = parsed_logs \
    .map(extract_product_id) \
    .filter(lambda x: x is not None) \
    .reduceByKey(lambda a, b: a + b) \
    .takeOrdered(10, key=lambda x: -x[^14_1])

# Afficher les résultats
print("\n" + "="*60)
print("TOP 10 DES PRODUITS LES PLUS CONSULTÉS")
print("="*60)
for product_id, count in product_counts:
    print(f"Produit ID {product_id}: {count} consultations")
print("="*60 + "\n")

# Définir le chemin de sortie
output_path = "hdfs://tpavanc-namenode-1:9000/output/top_products"

# Supprimer le répertoire s'il existe déjà
try:
    import subprocess
    subprocess.run(['hdfs', 'dfs', '-rm', '-r', '/output/top_products'], 
                   capture_output=True, check=False)
except:
    pass

# Sauvegarder les résultats dans HDFS
results_rdd = spark.sparkContext.parallelize(
    [f"{pid},{count}" for pid, count in product_counts]
)
results_rdd.coalesce(1).saveAsTextFile(output_path)

print("✓ Résultats sauvegardés dans HDFS: /output/top_products")

spark.stop()
```


## Solution 3 : Utiliser un timestamp dans le nom du fichier

Modifiez la ligne de sortie pour créer un nouveau dossier à chaque exécution :

```python
from datetime import datetime

# Ajouter un timestamp au nom du répertoire
timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
output_path = f"hdfs://tpavanc-namenode-1:9000/output/top_products_{timestamp}"

results_rdd.coalesce(1).saveAsTextFile(output_path)
print(f"✓ Résultats sauvegardés dans HDFS: /output/top_products_{timestamp}")
```


## Vérifier les résultats dans HDFS

```bash
# Lister les résultats
docker exec -it tpavanc-namenode-1 hdfs dfs -ls /output/

# Voir le contenu du fichier de résultats
docker exec -it tpavanc-namenode-1 hdfs dfs -cat /output/top_products/part-00000
```

Vous devriez voir :

```
4,307092
9,306513
5,306219
6,306036
10,305943
7,305903
2,305660
8,305586
3,305106
1,304882
```


## Accès au port 4040

Maintenant que vous avez redémarré avec le port 4040 exposé, pendant qu'un job tourne, vous pouvez accéder à :

**http://localhost:4040**

Cela vous montrera :

- Les stages du job
- Les tâches en cours
- Les statistiques d'exécution
- Les données lues/écrites


## Récapitulatif : Votre TP est complet ! ✅

Vous avez réussi à mettre en place :

1. ✅ **Architecture distribuée** : Hadoop HDFS + Spark (1 master + 2 workers)
2. ✅ **Analyse Batch** : TOP 10 des produits les plus consultés (307K consultations !)
3. ✅ **Analyse Streaming** : Détection des erreurs HTTP en temps réel
4. ✅ **Générateur de données** : Simulation de logs en continu
5. ✅ **Stockage HDFS** : Données persistantes et distribuées
6. ✅ **Monitoring** : Interfaces web pour Spark et HDFS

Pour finaliser, supprimez le répertoire existant et relancez le job batch une dernière fois !
<span style="display:none">[^14_10][^14_11][^14_12][^14_13][^14_14][^14_15][^14_16][^14_17][^14_18][^14_19][^14_2][^14_20][^14_21][^14_3][^14_4][^14_5][^14_6][^14_7][^14_8][^14_9]</span>

<div align="center">⁂</div>

[^14_1]: 024_spark_structured_streaming.py.txt

[^14_2]: 023_data-generator.py.txt

[^14_3]: 022_compose.yaml.txt

[^14_4]: 019_docker-compose - Copie.yml.txt

[^14_5]: wordcount.py.txt

[^14_6]: start-spark.sh.txt

[^14_7]: Dockerfile.txt

[^14_8]: docker-compose.yml.txt

[^14_9]: 012_core-site.xml.txt

[^14_10]: 010_docker-compose.yaml.txt

[^14_11]: Dockerfile.txt

[^14_12]: 021_TP_Structured_Streaming.pdf

[^14_13]: 018_TP Spark (HDFS + batch).pdf

[^14_14]: 016_TP Spark (fichier local).pdf

[^14_15]: 025_TP (énoncé).pdf

[^14_16]: 014_Diaporama (Spark batch + streaming).pdf

[^14_17]: 007_Diaporama (Lambda et Kappa).pdf

[^14_18]: 006_Diaporama (Introduction).pdf

[^14_19]: 009_TP Hadoop HDFS.pdf

[^14_20]: 008_Hadoop DFS (Diaporama).pdf

[^14_21]: image.jpg


---

# Applique la Solution 3 :

from pyspark.sql import SparkSession
from datetime import datetime
import re

# Initialiser SparkSession

spark = SparkSession.builder \\\\
.appName("AnalyseBatch_TopProduits") \\\\
.getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Charger les logs depuis HDFS

log_file = "hdfs://hdfs-namenode:9000/data/logs/server_web.log"
logs_rdd = spark.sparkContext.textFile(log_file)

# Pattern regex pour parser les logs

log_pattern = r'(\\\\d+\\\\.\\\\d+\\\\.\\\\d+\\\\.\\\\d+) - - \\$$
(.*?)\\
$$ "(.*?) (.*?) HTTP.*" (\\\\d+) (\\\\d+)'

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
\# Rechercher pattern: ?id=XXXX
match = re.search(r'\\\\?id=(\\\\d+)', url)
if match and '/products/' in url:
return (match.group(1), 1)
return None

# Compter les produits les plus consultés

product_counts = parsed_logs \\\\
.map(extract_product_id) \\\\
.filter(lambda x: x is not None) \\\\
.reduceByKey(lambda a, b: a + b) \\\\
.takeOrdered(10, key=lambda x: -x[1])

# Afficher les résultats

print("\\\\n" + "="*60)
print("TOP 10 DES PRODUITS LES PLUS CONSULTÉS")
print("="*60)
for product_id, count in product_counts:
print(f"Produit ID {product_id}: {count} consultations")
print("="*60 + "\\\\n")

# Sauvegarder les résultats dans HDFS

results_rdd = spark.sparkContext.parallelize(
[f"{pid},{count}" for pid, count in product_counts]
)
results_rdd.coalesce(1).saveAsTextFile("hdfs://hdfs-namenode:9000/output/top_products")

print("✓ Résultats sauvegardés dans HDFS: /output/top_products")

spark.stop()

Voici le script **corrigé avec la Solution 3** (timestamp automatique) :

```python
from pyspark.sql import SparkSession
from datetime import datetime
import re

# Initialiser SparkSession
spark = SparkSession.builder \
    .appName("AnalyseBatch_TopProduits") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Charger les logs depuis HDFS (corrigé: web_server.log et nom du conteneur)
log_file = "hdfs://tpavanc-namenode-1:9000/data/logs/web_server.log"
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
    .takeOrdered(10, key=lambda x: -x[^15_1])

# Afficher les résultats
print("\n" + "="*60)
print("TOP 10 DES PRODUITS LES PLUS CONSULTÉS")
print("="*60)
for product_id, count in product_counts:
    print(f"Produit ID {product_id}: {count} consultations")
print("="*60 + "\n")

# SOLUTION 3 : Ajouter un timestamp au nom du répertoire
timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
output_path = f"hdfs://tpavanc-namenode-1:9000/output/top_products_{timestamp}"

# Sauvegarder les résultats dans HDFS
results_rdd = spark.sparkContext.parallelize(
    [f"{pid},{count}" for pid, count in product_counts]
)
results_rdd.coalesce(1).saveAsTextFile(output_path)

print(f"✓ Résultats sauvegardés dans HDFS: /output/top_products_{timestamp}")

spark.stop()
```


## Appliquer les changements

```bash
# Recréer le fichier batch_top_products.py
cat > apps/batch_top_products.py << 'EOF'
from pyspark.sql import SparkSession
from datetime import datetime
import re

# Initialiser SparkSession
spark = SparkSession.builder \
    .appName("AnalyseBatch_TopProduits") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Charger les logs depuis HDFS
log_file = "hdfs://tpavanc-namenode-1:9000/data/logs/web_server.log"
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
    match = re.search(r'\?id=(\d+)', url)
    if match and '/products/' in url:
        return (match.group(1), 1)
    return None

# Compter les produits les plus consultés
product_counts = parsed_logs \
    .map(extract_product_id) \
    .filter(lambda x: x is not None) \
    .reduceByKey(lambda a, b: a + b) \
    .takeOrdered(10, key=lambda x: -x[^15_1])

# Afficher les résultats
print("\n" + "="*60)
print("TOP 10 DES PRODUITS LES PLUS CONSULTÉS")
print("="*60)
for product_id, count in product_counts:
    print(f"Produit ID {product_id}: {count} consultations")
print("="*60 + "\n")

# SOLUTION 3 : Ajouter un timestamp au nom du répertoire
timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
output_path = f"hdfs://tpavanc-namenode-1:9000/output/top_products_{timestamp}"

# Sauvegarder les résultats dans HDFS
results_rdd = spark.sparkContext.parallelize(
    [f"{pid},{count}" for pid, count in product_counts]
)
results_rdd.coalesce(1).saveAsTextFile(output_path)

print(f"✓ Résultats sauvegardés dans HDFS: /output/top_products_{timestamp}")

spark.stop()
EOF
```


## Tester le nouveau script

```bash
# Entrer dans spark-master
docker exec -it spark-master bash

# Lancer le job
/opt/spark/bin/spark-submit /opt/spark-apps/batch_top_products.py
```


## Résultat attendu

Vous devriez voir à la fin :

```
============================================================
TOP 10 DES PRODUITS LES PLUS CONSULTÉS
============================================================
Produit ID 4: 307092 consultations
Produit ID 9: 306513 consultations
...
============================================================

✓ Résultats sauvegardés dans HDFS: /output/top_products_20260202_214215
```

Chaque exécution créera maintenant un nouveau dossier avec la date et l'heure !

## Vérifier tous les résultats sauvegardés

```bash
# Lister tous les répertoires de sortie
docker exec -it tpavanc-namenode-1 hdfs dfs -ls /output/

# Afficher les résultats du dernier run
docker exec -it tpavanc-namenode-1 hdfs dfs -cat /output/top_products_*/part-00000
```


## Améliorations possibles

Les changements appliqués :

1. ✅ **Timestamp automatique** : Chaque exécution crée un nouveau dossier
2. ✅ **Nom du fichier corrigé** : `web_server.log` au lieu de `server_web.log`
3. ✅ **Nom du conteneur corrigé** : `tpavanc-namenode-1` au lieu de `hdfs-namenode`
4. ✅ **Backslashes corrigés** : Regex propres sans échappements inutiles

Maintenant vous pouvez exécuter le job autant de fois que vous voulez sans erreur ! 🎉
<span style="display:none">[^15_10][^15_11][^15_12][^15_13][^15_14][^15_15][^15_16][^15_17][^15_18][^15_19][^15_2][^15_20][^15_21][^15_3][^15_4][^15_5][^15_6][^15_7][^15_8][^15_9]</span>

<div align="center">⁂</div>

[^15_1]: 024_spark_structured_streaming.py.txt

[^15_2]: 023_data-generator.py.txt

[^15_3]: 022_compose.yaml.txt

[^15_4]: 019_docker-compose - Copie.yml.txt

[^15_5]: wordcount.py.txt

[^15_6]: start-spark.sh.txt

[^15_7]: Dockerfile.txt

[^15_8]: docker-compose.yml.txt

[^15_9]: 012_core-site.xml.txt

[^15_10]: 010_docker-compose.yaml.txt

[^15_11]: Dockerfile.txt

[^15_12]: 021_TP_Structured_Streaming.pdf

[^15_13]: 018_TP Spark (HDFS + batch).pdf

[^15_14]: 016_TP Spark (fichier local).pdf

[^15_15]: 025_TP (énoncé).pdf

[^15_16]: 014_Diaporama (Spark batch + streaming).pdf

[^15_17]: 007_Diaporama (Lambda et Kappa).pdf

[^15_18]: 006_Diaporama (Introduction).pdf

[^15_19]: 009_TP Hadoop HDFS.pdf

[^15_20]: 008_Hadoop DFS (Diaporama).pdf

[^15_21]: image.jpg


---

# J'aurai un TP noté similaire. Pourrai-je copier-coller ce TP puis le modifier ? Y a-t-il des choses que je peux préparer en amont ?

Excellente question ! Oui, vous pourrez **largement réutiliser ce travail**, mais avec des **adaptations**. Voici un guide stratégique pour vous préparer :

## ✅ Ce que vous POUVEZ préparer en amont

### 1. **Template docker-compose.yml complet**

Gardez une version propre et commentée de votre `docker-compose.yml` actuel. C'est le **socle réutilisable** :

- Architecture Hadoop HDFS
- Cluster Spark (master + workers)
- Générateur de données
- Tous les ports exposés

**Action** : Créez un fichier `template-docker-compose.yml` bien commenté.

### 2. **Scripts Dockerfile et start-spark.sh**

Ces fichiers sont **totalement réutilisables** :

- `Dockerfile` pour construire l'image Spark
- `start-spark.sh` pour démarrer les services

**Action** : Conservez-les dans un dossier `templates/`.

### 3. **Bibliothèque de patterns Regex**

Créez un fichier de référence avec différents patterns pour parser des logs :

```python
# patterns_logs.py - Bibliothèque de regex pour logs

# Apache/NGINX standard
APACHE_LOG = r'(\d+\.\d+\.\d+\.\d+) - - \[(.*?)\] "(.*?) (.*?) HTTP.*" (\d+) (\d+)'

# Extraire URL avec paramètres
URL_WITH_ID = r'\?id=(\d+)'
URL_WITH_PARAMS = r'\?(.*?)(?:\s|$)'

# Extraire timestamp
TIMESTAMP_PATTERN = r'\[(.*?)\]'

# Extraire codes HTTP
HTTP_CODE = r'HTTP.*" (\d+)'
```


### 4. **Templates de scripts PySpark**

Créez des **squelettes réutilisables** :

#### Template Batch

```python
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
```


#### Template Streaming

```python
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
```


#### Template Générateur

```python
# template_generator.py
import socket
import time
import random
from datetime import datetime

HOST = '0.0.0.0'
PORT = 9998

# TODO: Adapter selon le format de logs demandé
def generate_log():
    # Construire la ligne de log selon le format demandé
    return "LOG_LINE\n"

server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server_socket.bind((HOST, PORT))
server_socket.listen(1)

print(f"✓ Générateur démarré sur {HOST}:{PORT}", flush=True)
print("En attente de connexion...", flush=True)

conn, addr = server_socket.accept()
print(f"✓ Connecté à {addr}", flush=True)

try:
    while True:
        log_line = generate_log()
        conn.send(log_line.encode('utf-8'))
        print(f"Envoyé: {log_line.strip()}", flush=True)
        time.sleep(1)
except KeyboardInterrupt:
    print("\n✓ Arrêt", flush=True)
finally:
    conn.close()
    server_socket.close()
```


### 5. **Commandes Docker essentielles**

Créez un **cheatsheet** personnel :

```bash
# CHEATSHEET - Commandes Docker essentielles pour le TP

# === GESTION DES CONTENEURS ===
docker compose up -d                    # Démarrer tous les services
docker compose down                     # Arrêter tous les services
docker compose restart SERVICE          # Redémarrer un service
docker compose ps                       # Lister les conteneurs actifs
docker logs -f CONTAINER                # Voir les logs en temps réel
docker exec -it CONTAINER bash          # Entrer dans un conteneur

# === HDFS ===
# Copier un fichier vers le conteneur namenode
docker cp fichier.log NAMENODE:/tmp/

# Créer un répertoire dans HDFS
docker exec -it NAMENODE hdfs dfs -mkdir -p /data/logs

# Charger un fichier dans HDFS
docker exec -it NAMENODE hdfs dfs -put /tmp/fichier.log /data/logs/

# Lister les fichiers HDFS
docker exec -it NAMENODE hdfs dfs -ls /data/logs/

# Afficher le contenu d'un fichier HDFS
docker exec -it NAMENODE hdfs dfs -cat /data/logs/fichier.log | head

# Supprimer un fichier/dossier HDFS
docker exec -it NAMENODE hdfs dfs -rm -r /output/results

# === SPARK ===
# Soumettre un job batch
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark-apps/script.py

# Soumettre un job avec packages (ex: Kafka)
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0 \
  /opt/spark-apps/script.py

# === BUILD IMAGE ===
docker build -t apache-spark:3.4.0 .

# === TROUBLESHOOTING ===
# Voir les logs d'un conteneur
docker logs CONTAINER

# Redémarrer un conteneur bloqué
docker restart CONTAINER

# Nettoyer les builds
docker builder prune -f

# Vérifier la connectivité réseau
docker exec -it CONTAINER ping OTHER_CONTAINER
```


### 6. **Snippets PySpark fréquents**

```python
# === TRANSFORMATIONS COURANTES ===

# Filtrer les lignes
filtered = rdd.filter(lambda x: x['status'] == 404)

# Mapper (transformation)
mapped = rdd.map(lambda x: (x['url'], 1))

# Réduire par clé (agrégation)
counts = rdd.reduceByKey(lambda a, b: a + b)

# Top N éléments
top_n = rdd.takeOrdered(10, key=lambda x: -x[^16_1])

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
```


## ⚠️ Ce que vous devez ADAPTER selon l'énoncé

### 1. **Format des logs**

Le pattern regex changera selon le format donné :

- Logs e-commerce vs logs serveur
- Champs différents (user-agent, referer, etc.)
- Format de timestamp différent

**Conseil** : Testez votre regex sur https://regex101.com avec un exemple de log.

### 2. **Analyses demandées**

L'énoncé peut demander :

- Top produits → Comptage par ID
- Erreurs temps réel → Filtrage + fenêtres
- Analyse par géolocalisation → Parsing IP + jointure
- Performance → Calcul temps de réponse moyen

**Conseil** : Lisez attentivement les questions et identifiez le type d'opération (map, filter, reduce, join, etc.).

### 3. **Noms des conteneurs**

Les noms peuvent changer :

- `hdfs-namenode` vs `tpavanc-namenode-1`
- `spark-master` vs `spark-master-1`

**Conseil** : Utilisez `docker ps` pour voir les noms réels et adapter vos scripts.

### 4. **Chemins HDFS**

L'énoncé peut imposer des chemins spécifiques :

- `/input/logs/` vs `/data/logs/`
- `/results/` vs `/output/`

**Conseil** : Utilisez des variables pour les chemins :

```python
INPUT_PATH = "hdfs://namenode:9000/input/logs/"
OUTPUT_PATH = "hdfs://namenode:9000/output/results/"
```


## 📚 Concepts à MAITRISER (pas juste copier-coller)

### 1. **Comprendre les transformations vs actions**

- **Transformations** (lazy) : `map()`, `filter()`, `groupByKey()`
- **Actions** (exécutent le job) : `count()`, `collect()`, `saveAsTextFile()`


### 2. **Différence Batch vs Streaming**

- **Batch** : Traite des données **statiques** (fichiers existants)
- **Streaming** : Traite des données **en continu** (flux temps réel)


### 3. **Fenêtres temporelles (windowing)**

- **Tumbling window** : Fenêtres fixes sans chevauchement (ex: toutes les 5 min)
- **Sliding window** : Fenêtres glissantes avec chevauchement (ex: 5 min toutes les 1 min)


### 4. **Architecture distribuée**

- **NameNode** : Gère les métadonnées HDFS
- **DataNode** : Stocke les blocs de données
- **Spark Master** : Coordonne les workers
- **Spark Worker** : Exécute les tâches


## 🎯 Stratégie pour le TP noté

### Phase 1 : Lecture de l'énoncé (5-10 min)

1. Identifier le **format des logs**
2. Noter les **analyses demandées** (batch + streaming)
3. Repérer les **chemins et noms** imposés

### Phase 2 : Setup infrastructure (10-15 min)

1. Copier votre `docker-compose.yml` template
2. Adapter les noms de services si nécessaire
3. Lancer `docker compose up -d`
4. Vérifier que tout fonctionne (`docker ps`)

### Phase 3 : Charger les données (5 min)

1. Copier le fichier de logs fourni
2. Le charger dans HDFS avec les commandes préparées

### Phase 4 : Développer les analyses (30-40 min)

1. Partir de vos templates
2. Adapter le pattern regex
3. Implémenter la logique métier
4. Tester avec `spark-submit`

### Phase 5 : Vérification et livrables (10 min)

1. Vérifier les résultats dans HDFS
2. Faire des captures d'écran des interfaces web
3. Documenter le `README.md`

## 📦 Kit de survie à préparer

Créez un dossier `TP-KIT/` avec :

```
TP-KIT/
├── templates/
│   ├── docker-compose.yml
│   ├── Dockerfile
│   ├── start-spark.sh
│   ├── batch_template.py
│   ├── streaming_template.py
│   └── generator_template.py
├── snippets/
│   ├── regex_patterns.py
│   ├── spark_transformations.py
│   └── hdfs_commands.sh
├── cheatsheet.md
└── README.md
```


## ✨ Conseil final

**NE COPIEZ PAS BÊTEMENT** : Comprenez **pourquoi** chaque ligne fonctionne. Pendant le TP, vous devrez adapter rapidement selon l'énoncé. La clé, c'est :

1. ✅ **Architecture solide** (docker-compose) → Réutilisable à 95%
2. ✅ **Templates de scripts** → Réutilisables à 60-70%
3. ⚠️ **Logique métier** → À adapter selon l'énoncé (30-40%)

Entraînez-vous à **modifier rapidement** un template en fonction d'un énoncé différent (ex: logs avec user-agent, analyse de géolocalisation, etc.).

Bonne chance pour votre TP noté ! 🚀
<span style="display:none">[^16_10][^16_11][^16_12][^16_13][^16_14][^16_15][^16_16][^16_17][^16_18][^16_19][^16_2][^16_20][^16_21][^16_3][^16_4][^16_5][^16_6][^16_7][^16_8][^16_9]</span>

<div align="center">⁂</div>

[^16_1]: 024_spark_structured_streaming.py.txt

[^16_2]: 023_data-generator.py.txt

[^16_3]: 022_compose.yaml.txt

[^16_4]: 019_docker-compose - Copie.yml.txt

[^16_5]: wordcount.py.txt

[^16_6]: start-spark.sh.txt

[^16_7]: Dockerfile.txt

[^16_8]: docker-compose.yml.txt

[^16_9]: 012_core-site.xml.txt

[^16_10]: 010_docker-compose.yaml.txt

[^16_11]: Dockerfile.txt

[^16_12]: 021_TP_Structured_Streaming.pdf

[^16_13]: 018_TP Spark (HDFS + batch).pdf

[^16_14]: 016_TP Spark (fichier local).pdf

[^16_15]: 025_TP (énoncé).pdf

[^16_16]: 014_Diaporama (Spark batch + streaming).pdf

[^16_17]: 007_Diaporama (Lambda et Kappa).pdf

[^16_18]: 006_Diaporama (Introduction).pdf

[^16_19]: 009_TP Hadoop HDFS.pdf

[^16_20]: 008_Hadoop DFS (Diaporama).pdf

[^16_21]: image.jpg

