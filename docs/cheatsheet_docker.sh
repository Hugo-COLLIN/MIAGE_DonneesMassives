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
