"""Ventes par catégorie et minute, persistées dans MongoDB."""
from datetime import timezone

from bson.decimal128 import Decimal128
from pymongo import MongoClient
from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("Ventes en direct").master("local[2]")
    .config("spark.sql.shuffle.partitions", "3")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

schema = """
commande_id STRING, produit STRING, categorie STRING, quantite INT,
montant DECIMAL(12,2), horodatage STRING
"""
messages = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "commandes_live")
    .option("startingOffsets", "earliest")
    .load()
)
commandes = (
    messages.select(F.from_json(F.col("value").cast("string"), schema).alias("commande"))
    .select("commande.*")
    .withColumn("horodatage", F.to_timestamp("horodatage", "yyyy-MM-dd'T'HH:mm:ss"))
    .dropna(subset=["commande_id", "categorie", "montant", "horodatage"])
)
ventes = (
    commandes.withWatermark("horodatage", "1 minute")
    .groupBy(F.window("horodatage", "1 minute"), "categorie")
    .agg(F.count("*").alias("nb_commandes"), F.sum("montant").alias("ca_total"))
    .selectExpr("window.start AS debut", "window.end AS fin", "categorie", "nb_commandes", "ca_total")
)


def enregistrer_dans_mongo(micro_batch, batch_id):
    """Actualise le document de chaque catégorie et fenêtre modifiée."""
    compteur = 0
    with MongoClient("mongodb://mongo:27017") as client:
        collection = client.ecommerce.ventes_live
        for ligne in micro_batch.toLocalIterator():
            document = ligne.asDict()
            document["ca_total"] = Decimal128(document["ca_total"])
            identifiant = f"{document['debut'].isoformat()}|{document['categorie']}"
            for champ in ("debut", "fin"):
                # Les datetime PySpark naïfs sont rendus en UTC dans le conteneur.
                document[champ] = document[champ].replace(tzinfo=timezone.utc)
            collection.update_one({"_id": identifiant}, {"$set": document}, upsert=True)
            compteur += 1
    print(f"Batch {batch_id} traité dans MongoDB ({compteur} agrégats)", flush=True)


requete = (
    ventes.writeStream.foreachBatch(enregistrer_dans_mongo).outputMode("update")
    .option("checkpointLocation", "/travail/brique4_streaming/checkpoint_groupe10")
    .trigger(processingTime="10 seconds").start()
)
try:
    requete.awaitTermination()
finally:
    requete.stop()
    spark.stop()
