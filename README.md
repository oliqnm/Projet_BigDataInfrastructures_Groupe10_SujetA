# Groupe 10 · Sujet A · Suivi des ventes

Le projet archive 20 000 commandes dans HDFS, calcule les ventes historiques avec Spark, puis suit les commandes Kafka par catégorie et par minute. MongoDB stocke les résultats.

## Lancement sur macOS ou Linux

Ouvrir Docker Desktop et lancer les commandes depuis le dossier contenant ce README.

```bash
docker compose up -d --build
docker compose ps
docker exec labo python /scripts/verifier_environnement.py
bash mon_projet/brique1_stockage/archiver.sh
docker exec labo python /travail/brique2_batch/ventes_batch.py
bash mon_projet/brique3_ingestion/creer_topic.sh
```

Le dépôt HDFS doit être HEALTHY. Spark doit afficher trois tableaux et MongoDB doit contenir 16 documents historiques à partir de la base fournie.

Terminal 1, laisser Spark tourner.

```bash
docker exec -it labo python -u /travail/brique4_streaming/ventes_streaming.py
```

Terminal 2, publier des commandes pendant deux minutes.

```bash
docker exec labo python /scripts/producteur.py --sujet A --duree 120
```

Terminal 3, vérifier le flux et les résultats après un premier batch avec des agrégats.

```bash
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic commandes_live --from-beginning --max-messages 3 --timeout-ms 10000
docker exec -i mongo mongosh --quiet ecommerce < mon_projet/brique5_mongodb/requetes.js
```

Le checkpoint conserve la progression du consommateur. Les documents MongoDB sont mis à jour à chaque micro-lot pour une même catégorie et une même fenêtre. Les montants live varient selon les messages réellement publiés.

Arrêter Spark avec Ctrl+C, puis exécuter `docker compose down` pour arrêter le labo en conservant les volumes HDFS et MongoDB. Garder les conteneurs en place entre les répétitions si la continuité du topic Kafka est nécessaire.

Le guide `DEMO_ET_GIT.md` donne le déroulé de soutenance et de publication du code.
