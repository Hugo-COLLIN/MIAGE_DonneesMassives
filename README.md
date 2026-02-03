### Prérequis : Construire l'image Spark localement
1. Générer l'image Apache Spark : `docker build -t apache-spark:3.4.0 .`<br>⚠️ Attention : Cette construction peut prendre 5-10 minutes selon votre connexion internet.
2. Vérifier que l'image est créée : `docker images | grep apache-spark`

### PARTIE 1 : Configuration de l'architecture

```sh
docker compose up -d

# Vérifiez que tous les conteneurs sont lancés :
docker compose ps
```

### PARTIE 2 : Analyse BATCH - Top 10 des produits les plus consultés
0. Prérequis : server_web.log est dans data/ :
```sh
ls data/server_web.log
```
1. Charger les données dans HDFS :
```sh
# Copier le fichier dans le conteneur namenode
docker cp data/server_web.log dm-namenode-1:/tmp/

# Entrer dans le conteneur
docker exec -it dm-namenode-1 bash

# Créer un répertoire dans HDFS
hdfs dfs -mkdir -p /data/logs

# Copier le fichier vers HDFS
hdfs dfs -put /tmp/server_web.log /data/logs/

# Vérifier
hdfs dfs -ls /data/logs/
hdfs dfs -cat /data/logs/server_web.log | head

# Sortir du conteneur
exit
```

2. Exécuter l'analyse batch :
```sh
# Entrer dans le conteneur Spark Master
docker exec -it spark-master bash

# Soumettre le job
/opt/spark/bin/spark-submit /opt/spark-apps/batch_top_products.py

# ...
# ✓ Résultats sauvegardés dans HDFS: /output/top_products
# Produit ID 8: 305586 consultations
# Produit ID 3: 305106 consultations
# Produit ID 1: 304882 consultations
# ============================================================
# 
# ✓ Résultats sauvegardés dans HDFS: /output/top_products
# ============================================================
#
# ✓ Résultats sauvegardés dans HDFS: /output/top_products
# 
# ✓ Résultats sauvegardés dans HDFS: /output/top_products

# Sortir
exit
```

3. Vérifier les résultats
```sh
# Voir les résultats dans HDFS
docker exec -it dm-namenode-1 bash

hdfs dfs -cat /output/top_products_*/part-00000
# 4,307092
# 9,306513
# ...

exit
```

### PARTIE 3 : Analyse STREAM - Détection des erreurs en temps réel

0. `docker compose restart data-generator`
1. `docker logs -f data-generator`
2. Dans un nouveau terminal (laissez le premier terminal avec docker logs -f ouvert pour voir les logs) :
```sh
# Entrer dans spark-master
docker exec -it spark-master bash

# Lancer le job streaming
cd /opt/spark
./bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark-apps/stream_error_detection.py
```

3. Vérification :
```sh
docker exec -it dm-namenode-1 hdfs dfs -ls /output/ 
# Found 2 items
# drwxr-xr-x   - root supergroup          0 2026-02-02 20:38 /output/top_products
# drwxr-xr-x   - root supergroup          0 2026-02-02 21:45 /output/top_products_20260202_214526

docker exec -it dm-namenode-1 hdfs dfs -cat /output/top_products_*/part-00000
# 4,307092
# 9,306513
# 5,306219
# 6,306036
# 10,305943
# 7,305903
# 2,305660
# 8,305586
# 3,305106
# 1,304882
```

### PARTIE 4 : Monitoring et Résultats
Interfaces Web à consulter
- Spark Master UI : http://localhost:8080
- HDFS NameNode UI : http://localhost:9870
- Spark Application UI : http://localhost:4040 (pendant l'exécution)

Interpréter les résultats
- Batch : Vous verrez le classement des 10 produits les plus consultés avec leur nombre de vues
​- Stream : Des alertes s'affichent lorsqu'un pic d'erreurs est détecté sur une fenêtre glissante