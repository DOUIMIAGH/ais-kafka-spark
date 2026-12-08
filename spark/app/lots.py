from datetime import datetime, timezone

import requests
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from config import API, BOOTSTRAP, JETON, MA_ZONE, POSITIONS, ZONES
from heure_evenement import heure_evenement


RAPPORT_POSITION = StructType([
    StructField("Latitude", DoubleType()),
    StructField("Longitude", DoubleType()),
    StructField("Timestamp", IntegerType()),
])

SCHEMA = StructType([
    StructField("gw_received_at", StringType()),
    StructField("gw_seq", LongType()),
    StructField("MetaData", StructType([
        StructField("MMSI", LongType()),
        StructField("time_utc", StringType()),
    ])),
    StructField("MessageType", StringType()),
    StructField("Message", StructType([
        StructField("PositionReport", RAPPORT_POSITION),
        StructField("StandardClassBPositionReport", RAPPORT_POSITION),
    ])),
])

def structurer(raw):
    messages = (
        raw.select(
            F.from_json(
                F.col("value").cast("string"),
                SCHEMA,
            ).alias("m"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
        .select("m.*", "kafka_timestamp")
    )

    return messages.select(
        F.col("MessageType").alias("type"),
        F.col("MetaData.MMSI").alias("mmsi"),
        F.coalesce(
            F.col("Message.PositionReport.Latitude"),
            F.col("Message.StandardClassBPositionReport.Latitude"),
        ).alias("lat"),
        F.coalesce(
            F.col("Message.PositionReport.Longitude"),
            F.col("Message.StandardClassBPositionReport.Longitude"),
        ).alias("lon"),
        F.col("MetaData.time_utc").alias("time_utc"),
        F.coalesce(
            F.col("Message.PositionReport.Timestamp"),
            F.col("Message.StandardClassBPositionReport.Timestamp"),
        ).alias("Timestamp"),
        F.col("gw_seq"),
        F.col("gw_received_at").cast("timestamp").alias("gw_received_at"),
        F.col("kafka_timestamp"),
    )

def nettoyer(messages):
    return (
        messages
        .where(
            F.col("type").isin(
                "PositionReport",
                "StandardClassBPositionReport",
            )
        )
        .where(
            (F.col("mmsi") > 0)
            & (F.col("mmsi") <= 999999999)
        )
        .where(
            F.col("lat").between(-90, 90)
            & F.col("lon").between(-180, 180)
        )
        .withColumn(
            "ts",
            heure_evenement(
                F.col("time_utc"),
                F.col("Timestamp"),
            ),
        )
    )

def calculer(pos, zones):
    zones = F.broadcast(zones)

    dedans = (
        (pos.lat >= zones.lat_min)
        & (pos.lat < zones.lat_max)
        & (pos.lon >= zones.lon_min)
        & (pos.lon < zones.lon_max)
    )

    return (
        pos.join(zones, dedans)
        .groupBy(
            "zone",
            F.window("ts", "5 minutes"),
        )
        .agg(
            F.approx_count_distinct("mmsi").alias("navires"),
            F.count("*").alias("messages"),
        )
    )

def ecrire(pos, trafic):
    (
        pos.withColumn("jour", F.to_date("ts"))
        .repartition("jour")
        .write.mode("overwrite")
        .partitionBy("jour")
        .parquet(POSITIONS)
    )

    debut = F.date_format(
        "window.start",
        "yyyy-MM-dd'T'HH:mm:ss'Z'",
    )

    lignes = (
        trafic
        .where(F.col("zone") == MA_ZONE)
        .select(
            "zone",
            debut.alias("debut"),
            "navires",
            "messages",
        )
        .orderBy("debut")
        .collect()
    )

    envoi = datetime.now(timezone.utc).isoformat()

    try:
        reponse = requests.post(
            f"{API}/v1/results",
            params={"token": JETON},
            json={
                "type": "trafic",
                "schema": 1,
                "sent_at": envoi,
                "items": [ligne.asDict() for ligne in lignes],
            },
            timeout=30,
        )
    except requests.RequestException:
        raise RuntimeError(
            "Échec de la connexion à la plateforme."
        ) from None

    if not reponse.ok:
        raise RuntimeError(
            f"Envoi refusé, statut HTTP {reponse.status_code}."
        )

    print(f"Tranches envoyées pour {MA_ZONE} : {len(lignes)}")

def main():
    spark = SparkSession.builder.appName("lots").getOrCreate()

    raw = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", "ais.jour")
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )

    print(f"Messages Kafka : {raw.count()}")

    messages = structurer(raw)
    messages.printSchema()
    messages.show(5, truncate=False)

    pos = nettoyer(messages).cache()
    print(f"Positions nettoyées : {pos.count()}")
    pos.select(
        "type",
        "mmsi",
        "lat",
        "lon",
        "ts",
    ).show(5, truncate=False)

    zones = spark.read.json(ZONES)
    trafic = calculer(pos, zones).cache()

    print(f"Tranches calculées : {trafic.count()}")
    trafic.orderBy("zone", "window").show(10, truncate=False)

    ecrire(pos, trafic)

    spark.stop()

if __name__ == "__main__":
    main()
