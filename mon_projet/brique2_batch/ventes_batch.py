"""Analyse du CSV extrait de HDFS et publication des résultats dans MongoDB."""
from bson.decimal128 import Decimal128
from pymongo import MongoClient
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("Ventes historiques").master("local[2]").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
schema = """
horodatage STRING, commande_id STRING, client_id STRING, produit STRING,
categorie STRING, quantite INT, prix_unitaire DECIMAL(12,2), pays STRING
"""
try:
    commandes = (
        spark.read.option("header", True).option("mode", "FAILFAST").schema(schema)
        .csv("file:///donnees/commandes_historique_depuis_hdfs.csv")
        .withColumn("montant", F.col("quantite") * F.col("prix_unitaire"))
    )
    par_categorie = commandes.groupBy("categorie").agg(
        F.sum("montant").alias("ca_total"),
        F.countDistinct("commande_id").alias("nb_commandes"),
    ).orderBy(F.desc("ca_total"), "categorie")
    top_produits = commandes.groupBy("produit").agg(
        F.sum("quantite").alias("quantite_totale"),
    ).orderBy(F.desc("quantite_totale"), "produit").limit(5)
    par_pays = commandes.groupBy("pays").agg(
        F.sum("montant").alias("ca_total"),
    ).orderBy(F.desc("ca_total"), "pays")

    with MongoClient("mongodb://mongo:27017") as client:
        collection = client.ecommerce.ventes_historique
        for analyse, dimension, tableau in [
            ("par_categorie", "categorie", par_categorie),
            ("top_produits", "produit", top_produits),
            ("par_pays", "pays", par_pays),
        ]:
            print(analyse)
            tableau.show(truncate=False)
            ids = []
            for ligne in tableau.collect():
                document = ligne.asDict()
                document["analyse"] = analyse
                if "ca_total" in document:
                    document["ca_total"] = Decimal128(document["ca_total"])
                identifiant = f"{analyse}:{document[dimension]}"
                ids.append(identifiant)
                collection.update_one({"_id": identifiant}, {"$set": document}, upsert=True)
            collection.delete_many({"analyse": analyse, "_id": {"$nin": ids}})
        print("Documents historiques enregistrés :", collection.count_documents({}))
finally:
    spark.stop()
