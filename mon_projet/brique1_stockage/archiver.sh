#!/usr/bin/env bash
set -euo pipefail
fichier=/projet/ecommerce/commandes_historique.csv
docker exec hadoop hdfs dfs -mkdir -p /projet/ecommerce
if ! docker exec hadoop hdfs dfs -test -e "$fichier"; then
    docker exec hadoop hdfs dfs -put /donnees/commandes_historique.csv "$fichier"
fi
docker exec hadoop hdfs dfs -ls "$fichier"
docker exec hadoop hdfs fsck "$fichier" -files -blocks -locations
docker exec hadoop hdfs dfs -get -f "$fichier" /donnees/commandes_historique_depuis_hdfs.csv
docker exec labo ls -l /donnees/commandes_historique_depuis_hdfs.csv
