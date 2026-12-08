import json
import os
import time
from datetime import datetime, timezone
from urllib.parse import quote

import requests
from confluent_kafka import Consumer, KafkaException


TYPES_POSITIONS = (
    "PositionReport",
    "StandardClassBPositionReport",
    "ExtendedClassBPositionReport",
)
# 1 000 positions restent confortablement sous la limite de 1 Mo par lot.
TAILLE_LOT = 1000


def extraire_position(donnees):
    type_message = donnees["MessageType"]
    if type_message not in TYPES_POSITIONS:
        return None

    metadonnees = donnees["MetaData"]
    mmsi = metadonnees.get("MMSI")
    lat = metadonnees.get("latitude")
    lon = metadonnees.get("longitude")
    if type(mmsi) is not int or not 100000000 <= mmsi <= 999999999:
        print("Position ignorée : MMSI invalide.")
        return None
    if not (
        type(lat) in (int, float) and -90 <= lat <= 90
        and type(lon) in (int, float) and -180 <= lon <= 180
    ):
        print("Position ignorée : coordonnées invalides.")
        return None

    rapport = donnees["Message"][type_message]
    position = {
        "mmsi": mmsi,
        "lat": lat,
        "lon": lon,
        # gw_received_at est le timestamp UTC ISO 8601 demandé par l'endpoint.
        "ts": donnees["gw_received_at"],
        "gw_seq": donnees["gw_seq"],
    }
    sog = rapport.get("Sog")
    if type(sog) in (int, float) and 0 <= sog <= 102.2:
        position["sog"] = sog
    for source, cible in (
        ("Cog", "cog"),
        ("TrueHeading", "heading"),
    ):
        valeur = rapport.get(source)
        if type(valeur) in (int, float) and 0 <= valeur < 360:
            position[cible] = valeur
    nav_status = rapport.get("NavigationalStatus")
    if type(nav_status) is int and 0 <= nav_status <= 15:
        position["nav_status"] = nav_status
    nom = (metadonnees.get("ShipName") or rapport.get("Name") or "").strip()
    if nom:
        position["name"] = nom
    return position


def envoyer_positions(url, positions, jeton):
    items = list(positions.values())
    for debut in range(0, len(items), TAILLE_LOT):
        lot = items[debut:debut + TAILLE_LOT]
        payload = {
            "type": "positions",
            "schema": 1,
            "sent_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "items": lot,
        }
        try:
            reponse = requests.post(url, json=payload, timeout=10)
        except requests.RequestException:
            # L'exception peut contenir l'URL et son jeton : ne pas l'afficher.
            print(f"Erreur HTTP : envoi de {len(lot)} positions échoué, à réessayer.")
            return False

        print(f"HTTP {reponse.status_code} : {len(lot)} position(s) envoyée(s).")
        try:
            bilan = reponse.json()
            lignes = []
            for champ in ("accepted", "rejected", "errors"):
                valeur = str(bilan.get(champ)).replace(url, "[URL masquée]")
                if jeton:
                    valeur = valeur.replace(jeton, "[jeton masqué]")
                    valeur = valeur.replace(quote(jeton, safe=""), "[jeton masqué]")
                lignes.append(f"{champ} : {valeur}")
            print("\n".join(lignes))
        except (ValueError, AttributeError):
            print("Réponse JSON invalide ou inattendue.")
        if reponse.status_code != 200:
            return False
    return True


def main():
    jeton = os.environ["JETON"]
    url = "https://ais.nordoc.info/v1/results?token=" + quote(jeton, safe="")
    consommateur = Consumer({
        "bootstrap.servers": "localhost:9092,localhost:9094,localhost:9096",
        "group.id": "suivi",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    positions = {}
    dernier_envoi = time.monotonic()

    try:
        consommateur.subscribe(["ais.brut"])
        while True:
            try:
                message = consommateur.poll(1.0)
            except KafkaException as erreur:
                print(f"Erreur Kafka : {erreur}")
                message = None

            if message is not None:
                if message.error():
                    print(f"Erreur Kafka : {message.error()}")
                else:
                    try:
                        position = extraire_position(json.loads(message.value()))
                        if position is not None:
                            mmsi = position["mmsi"]
                            precedente = positions.get(mmsi)
                            if precedente is None or position["gw_seq"] > precedente["gw_seq"]:
                                positions[mmsi] = position
                    except (ValueError, UnicodeDecodeError, KeyError, TypeError):
                        print("Message JSON invalide ou incomplet : ignoré.")

            if time.monotonic() - dernier_envoi >= 5:
                if positions and envoyer_positions(url, positions, jeton):
                    # HTTP 200 pour tous les lots autorise le commit, même avec des rejets.
                    try:
                        resultats = consommateur.commit(asynchronous=False)
                        erreurs = [p.error for p in resultats or [] if p.error is not None]
                        if erreurs:
                            print(f"Erreur de validation Kafka : {erreurs}")
                        else:
                            positions.clear()
                    except KafkaException as erreur:
                        print(f"Erreur de validation Kafka : {erreur}")
                dernier_envoi = time.monotonic()
    except KeyboardInterrupt:
        print("Arrêt du consommateur.")
    except KafkaException as erreur:
        print(f"Erreur Kafka : {erreur}")
    finally:
        try:
            consommateur.close()
        except KafkaException as erreur:
            print(f"Erreur de fermeture Kafka : {erreur}")


if __name__ == "__main__":
    main()

