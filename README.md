# AIS Kafka Spark

Projet Data/IA issu de deux TP Big Data : ingestion de messages AIS avec Kafka, nettoyage PySpark et calcul du trafic maritime par zone, en batch puis en Structured Streaming.

## Parcours d’un message

`kafka/producteur.py` lit le flux WebSocket AIS, conserve le JSON original et l’envoie dans Kafka avec le MMSI comme clé. `spark/app/lots.py` parse le JSON, garde les rapports de position, contrôle le MMSI et les coordonnées, puis reconstruit le temps de l’événement. Les positions sont associées aux zones par jointure géographique et regroupées en fenêtres fixes de cinq minutes. Le même pipeline est réutilisé par `spark/app/flux.py` en streaming.

Pour chaque couple `(zone, fenêtre)`, `messages` est le nombre de positions et `navires` le nombre approximatif de MMSI distincts (`approx_count_distinct`). Un doublon augmente donc `messages`, mais pas nécessairement `navires`. En streaming, un watermark borne l’état et `dropDuplicatesWithinWatermark(["gw_seq"])` élimine les répétitions connues dans ce délai.

Le checkpoint Spark mémorise les offsets Kafka, les commits et l’état des opérateurs. Après un arrêt, relancer la requête avec le même `checkpointLocation` reprend au dernier lot validé ; `foreachBatch` peut revoir le même `batch_id`, donc la destination doit être idempotente. Lors du TP, le lot 5 a été repris avec 500 messages et les 558 fenêtres finales étaient identiques à celles du traitement watermark long.

## Résultats vérifiés

Les preuves du rendu indiquent 1 717 831 messages lus, 869 014 positions valides et 869 001 positions rattachées à une zone. Pour Singapour, 289 fenêtres ont été publiées : 288 sur la journée et une fenêtre à 23 h 55 la veille, due à la reconstruction du temps événementiel. Ces valeurs ont été recoupées avec `preuves/positions.txt`, `preuves/reprise.txt`, `preuves/comparaison.txt` et les journaux Structured Streaming du rendu original ; ces preuves ne sont pas publiées, car elles contiennent des chemins de plateforme, des journaux volumineux ou des captures privées.

## Dépendances et exécution

Les bibliothèques Python sont listées dans `requirements.txt`. Le TP utilisait Kafka 4.3.2, PySpark 4.1.3, Java 17, le connecteur Spark-Kafka 4.1.3 et le connecteur S3A fourni par la plateforme du cours.

Deux modules fournis par le cours sont volontairement exclus : `config.py` (variables `API`, `BOOTSTRAP`, `JETON`, `MA_ZONE`, `POSITIONS`, `ZONES`) et `heure_evenement.py` (reconstruction UTC du temps AIS). Il faut les placer à la racine du projet Spark pour exécuter les scripts. Les fichiers de zones, les topics Kafka, le stockage S3A et l’API AIS sont également propres à la plateforme pédagogique. Le secret `JETON` doit rester dans l’environnement, jamais dans Git.

Exemples dans l’environnement du cours :

```bash
python kafka/producteur.py --adresse /v1/replay --topic ais.jour \
  --journal recus.log --filtre filtre_zones.txt --journee 2026-10-28 --vitesse 100

spark-submit spark/app/lots.py
spark-submit spark/app/flux.py
```

## Vérification locale

Les quatre scripts ont été compilés avec `py_compile`. Le filtrage AIS de `kafka/consommateur.py` a été exécuté sur les exemples du TP. Le pipeline distribué a été vérifié dans le code et dans les preuves du rendu, mais n’a pas été rejoué localement pour ce dépôt : il dépend du cluster Kafka, de S3A, des modules fournis et de l’API privée du cours.

