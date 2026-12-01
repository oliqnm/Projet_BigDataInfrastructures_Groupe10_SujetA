# Démonstration et dépôt Git

## Soutenance de 10 à 15 minutes

| Temps | Écran et commentaire |
|---|---|
| 0–2 min | Expliquer les deux besoins, analyse historique et suivi minute par minute. |
| 2–4 min | Présenter le schéma et les rôles de HDFS, Spark, Kafka et MongoDB. |
| 4–6 min | Montrer HDFS HEALTHY et les trois tableaux Spark. Faire remarquer les 16 documents historiques. |
| 6–10 min | Montrer le topic Kafka, démarrer Spark puis le producteur. Afficher les fenêtres Sport et le classement dans MongoDB. |
| 10–12 min | Expliquer le checkpoint, l’upsert, le watermark et la limite d’un déploiement à un seul broker. |
| 12–15 min | Répondre aux questions. |

## Enregistrer sur Mac

1. Préparer les trois terminaux et lancer Docker avant l’enregistrement.
2. Appuyer sur Maj + Commande + 5. Choisir d’enregistrer la portion sélectionnée et, dans Options, choisir le microphone si tu commentes.
3. Enregistrer 3 à 5 minutes. Montrer HDFS, un résultat Spark, la publication Kafka, puis les deux requêtes MongoDB. Mettre la police des terminaux assez grande avant de filmer.
4. Arrêter la capture avec le bouton de la barre des menus. Si macOS produit un MOV, le convertir avec FFmpeg.

```bash
ffmpeg -i "Capture d’écran.mov" -c:v libx264 -pix_fmt yuv420p -c:a aac -movflags +faststart Demo_Groupe10_SujetA.mp4
```

La vidéo fournie avec les livrables monte les captures de l’exécution du groupe. Cet enregistrement sur ton Mac permet d’obtenir une démo filmée en continu et commentée.

## Publier le dépôt GitHub

Le bundle fourni contient le commit initial sur la branche main. Depuis le répertoire où les livrables ont été décompressés, le cloner dans un nouveau dossier.

```bash
git clone Projet_BigDataInfrastructures_Groupe10_SujetA.bundle Groupe10_Git
cd Groupe10_Git
git status
```

Créer sur GitHub un dépôt privé vide nommé `Projet_BigDataInfrastructures_Groupe10_SujetA`. Laisser les options de création d’un README, d’un .gitignore et d’une licence décochées. Copier son URL HTTPS et remplacer TON-COMPTE dans la commande.

```bash
git remote set-url origin https://github.com/TON-COMPTE/Projet_BigDataInfrastructures_Groupe10_SujetA.git
git push -u origin main
```

Ouvrir ensuite le dépôt et vérifier la présence du README et des cinq dossiers de code. Donner l’accès à l’enseignant selon les consignes du cours.
