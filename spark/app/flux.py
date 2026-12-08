import json
import os
import time
from datetime import datetime, timezone

import requests
from pyspark.sql import SparkSession, functions as F

from app.lots import calculer, nettoyer, structurer
from config import API, BOOTSTRAP, JETON, MA_ZONE, POSITIONS, ZONES

DELAI_COURT = "64 seconds"
DELAI_LONG = "21 minutes"
TOPIC = os.environ.get("TOPIC", "ais.incidents")
SEULE_REQUETE = os.environ.get("SEULE_REQUETE", "")


def lire_incidents_batch(spark):
    return (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )

def lire_incidents_stream(spark):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

def filtrer_periode(positions):
    debut = F.to_timestamp(F.lit("2026-10-28 10:00:00"))
    fin = F.to_timestamp(F.lit("2026-10-28 13:00:00"))

    return positions.where(
        (F.col("ts") >= debut)
        & (F.col("ts") < fin)
    )


def construire_trafic_stream(positions, zones, delai, dedupliquer):
    positions_avec_watermark = positions.withWatermark("ts", delai)

    if dedupliquer:
        positions_avec_watermark = (
            positions_avec_watermark
            .dropDuplicatesWithinWatermark(["gw_seq"])
        )

    return calculer(positions_avec_watermark, zones)

def creer_traitement_lot(nom, envoyer_plateforme):
    def traiter_lot(lot, batch_id):
        print(
            f"{nom} — début batch {batch_id}",
            flush=True,
        )
        lignes = (
            lot.select(
                "zone",
                F.col("window.start").alias("debut"),
                "navires",
                "messages",
            )
            .orderBy("zone", "debut")
            .collect()
        )

        os.makedirs("/work/resultats", exist_ok=True)
        chemin = f"/work/resultats/{nom}.jsonl"

        items = []
        with open(chemin, "a", encoding="utf-8") as sortie:
            for ligne in lignes:
                item = {
                    "zone": ligne.zone,
                    "debut": (
                        ligne.debut
                        .replace(tzinfo=timezone.utc)
                        .isoformat()
                        .replace("+00:00", "Z")
                    ),
                    "navires": ligne.navires,
                    "messages": ligne.messages,
                }
                items.append(item)

                trace = {"batch_id": batch_id, **item}
                sortie.write(
                    json.dumps(trace, ensure_ascii=False) + "\n"
                )

        a_envoyer = [
            item for item in items
            if envoyer_plateforme and item["zone"] == MA_ZONE
        ]

        if a_envoyer:
            try:
                reponse = requests.post(
                    f"{API}/v1/results",
                    params={"token": JETON},
                    json={
                        "type": "trafic",
                        "schema": 1,
                        "sent_at": datetime.now(timezone.utc).isoformat(),
                        "items": a_envoyer,
                    },
                    timeout=30,
                )
                reponse.raise_for_status()
            except requests.RequestException as erreur:
                statut = (
                    erreur.response.status_code
                    if erreur.response is not None
                    else "sans réponse"
                )
                raise RuntimeError(
                    f"Échec de l'envoi, statut {statut}"
                ) from None

        print(
            f"{nom} — batch {batch_id} : "
            f"{len(items)} tranche(s), "
            f"{len(a_envoyer)} envoyée(s)"
        )

    return traiter_lot

def demarrer_requete(nom, trafic, envoyer_plateforme):
    return (
        trafic.writeStream
        .queryName(nom)
        .outputMode("append")
        .foreachBatch(
            creer_traitement_lot(nom, envoyer_plateforme)
        )
        .option(
            "checkpointLocation",
            f"/work/checkpoint/{nom}",
        )
        .trigger(processingTime="2 seconds")
        .start()
    )

def suivre_requetes(requetes):
    derniers_lots = {
        nom: None for nom in requetes
    }

    try:
        while any(
            requete.isActive
            for requete in requetes.values()
        ):
            for nom, requete in requetes.items():
                progression = requete.lastProgress

                if (
                    progression is not None
                    and progression["batchId"]
                    != derniers_lots[nom]
                ):
                    chemin = (
                        f"/work/preuves/journal_{nom}.jsonl"
                    )
                    with open(
                        chemin,
                        "a",
                        encoding="utf-8",
                    ) as journal:
                        journal.write(
                            json.dumps(
                                progression,
                                ensure_ascii=False,
                                default=str,
                            )
     
                            + "\n"
                        )

                    derniers_lots[nom] = progression["batchId"]

                if (
                    not requete.isActive
                    and requete.exception() is not None
                ):
                    raise RuntimeError(
                        f"La requête {nom} s'est arrêtée : "
                        f"{requete.exception()}"
                    )

            time.sleep(0.5)

    except KeyboardInterrupt:
        print("Arrêt demandé : fermeture des trois requêtes.")

    finally:
        for requete in requetes.values():
            if requete.isActive:
                requete.stop()

def mesurer_retards(positions):
    positions = positions.cache()
    nombre_positions = positions.count()

    retards = (
        positions.select(
            (
                F.col("gw_received_at").cast("double")
                - F.col("ts").cast("double")
            ).alias("retard_secondes")
        )
        .where(F.col("retard_secondes").isNotNull())
        .cache()
    )

    nombre_retards = retards.count()
    mediane, p95, p99 = retards.approxQuantile(
        "retard_secondes",
        [0.50, 0.95, 0.99],
        0.001,
    )
    maximum = (
        retards.agg(F.max("retard_secondes").alias("maximum"))
        .first()["maximum"]
    )

    repetitions = (
        positions.groupBy("gw_seq")
        .count()
        .where(F.col("count") > 1)
        .cache()
    )
    sequences_repetees = repetitions.count()
    messages_en_double = (
        repetitions.agg(
            F.sum(F.col("count") - 1).alias("supplementaires")
        ).first()["supplementaires"]
        or 0
    )

    lignes = [
        "Mesures sur ais.incidents",
        f"Positions valides : {nombre_positions}",
        f"Retards mesurés : {nombre_retards}",
        f"Médiane : {mediane:.3f} secondes",
        f"p95 : {p95:.3f} secondes",
        f"p99 : {p99:.3f} secondes",
        f"Maximum : {maximum:.3f} secondes",
        f"gw_seq répétés : {sequences_repetees}",
        f"Messages supplémentaires dus aux doublons : {messages_en_double}",
    ]

    with open("/work/preuves/retards.txt", "w", encoding="utf-8") as preuve:
        preuve.write("\n".join(lignes) + "\n")

    print("\n".join(lignes))

    repetitions.unpersist()
    retards.unpersist()
    positions.unpersist()

    return {
        "mediane": mediane,
        "p95": p95,
        "p99": p99,
        "maximum": maximum,
        "gw_seq_repetes": sequences_repetees,
        "messages_en_double": messages_en_double,
    }   

def calculer_verite(spark):
    positions = (
        filtrer_periode(
            spark.read.parquet(POSITIONS)
        )
        .cache()
    )

    zones = spark.read.json(ZONES)
    verite = calculer(positions, zones).cache()

    nombre_positions = positions.count()
    nombre_tranches = verite.count()

    (
        verite.coalesce(1).write
        .mode("overwrite")
        .parquet("/work/verite")
    )

    print(f"Positions de référence entre 10:00 et 13:00 : {nombre_positions}")
    print(f"Tranches de référence : {nombre_tranches}")

    verite.orderBy("zone", "window").show(10, truncate=False)

    verite.unpersist()
    positions.unpersist()


def preparer_experience():
    spark = SparkSession.builder.appName("mesures-incidents").getOrCreate()

    raw = lire_incidents_batch(spark)
    print(f"Messages lus dans ais.incidents : {raw.count()}")

    positions = nettoyer(structurer(raw))
    mesurer_retards(positions)

    calculer_verite(spark)

    spark.stop()

def main():
    spark = SparkSession.builder.appName("flux-incidents").getOrCreate()

    # Six partitions suffisent ici : le topic Kafka en possède six.
    spark.conf.set("spark.sql.shuffle.partitions", "6")

    raw = lire_incidents_stream(spark)
    positions = filtrer_periode(
        nettoyer(structurer(raw))
    )
    zones = spark.read.json(ZONES)

    configurations = [
        ("wm-court", DELAI_COURT, True, False),
        ("wm-long", DELAI_LONG, True, True),
        ("sans-dedup", DELAI_LONG, False, False),
    ]

    if SEULE_REQUETE:
        configurations = [
            (
                SEULE_REQUETE,
                DELAI_LONG,
                True,
                SEULE_REQUETE == "reprise",
            )
        ]

    requetes = {}

    try:
        for nom, delai, dedupliquer, envoyer in configurations:
            trafic = construire_trafic_stream(
                positions,
                zones,
                delai,
                dedupliquer,
            )
            requetes[nom] = demarrer_requete(
                nom,
                trafic,
                envoyer,
            )

        print("Les trois requêtes sont démarrées.")
        print("Lancez maintenant le rejeu dans un autre terminal.")
        print("Après la fin du rejeu, attendez quelques lots puis faites Ctrl+C.")

        suivre_requetes(requetes)

    finally:
        for requete in requetes.values():
            if requete.isActive:
                requete.stop()

        spark.stop()

if __name__ == "__main__":
    main()     


