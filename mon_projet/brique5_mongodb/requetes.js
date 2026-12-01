const ventes = db.getSiblingDB("ecommerce");

print("Documents historiques");
print(ventes.ventes_historique.countDocuments({}));

print("Fenêtres Sport les plus récentes");
printjson(ventes.ventes_live.find({ categorie: "Sport" }, { _id: 0 })
    .sort({ debut: -1 }).limit(5).toArray());

print("Chiffre d’affaires total par catégorie");
printjson(ventes.ventes_live.aggregate([
    { $group: { _id: "$categorie", ca_total: { $sum: "$ca_total" } } },
    { $sort: { ca_total: -1, _id: 1 } },
]).toArray());
