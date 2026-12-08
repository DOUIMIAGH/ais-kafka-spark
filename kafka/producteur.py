import argparse
import json
import os
import time
from urllib.parse import parse_qsl, urlencode, urljoin

from confluent_kafka import Producer
from websockets.exceptions import ConnectionClosedOK, WebSocketException
from websockets.sync.client import connect


def livraison(erreur, _message):
    if erreur is not None:
        print(f"Erreur de livraison Kafka : {erreur}")


def main():
    parser = argparse.ArgumentParser(description="Envoyer le flux AIS vers Kafka.")
    parser.add_argument(
        "--adresse", required=True,
        help="Adresse WebSocket, par exemple /v1/live ou /v1/replay.",
    )
    parser.add_argument("--topic", required=True, help="Topic Kafka de destination.")
    parser.add_argument("--journal", required=True, help="Fichier de journal des gw_seq.")
    filtre = parser.add_mutually_exclusive_group(required=True)
    filtre.add_argument("--bbox", help="Zone géographique du flux.")
    filtre.add_argument("--filtre", help="Fichier contenant les paramètres bbox.")
    parser.add_argument("--journee", help="Journée à rejouer.")
    parser.add_argument("--debut", help="Heure UTC de début du rejeu.")
    parser.add_argument("--fin", help="Heure UTC de fin du rejeu.")
    parser.add_argument(
    "--vitesse", type=int, default=1, help="Vitesse du rejeu (1 par défaut).",
    )
    parser.add_argument("--incidents", help="Type d'incidents du rejeu.")
    parser.add_argument("--graine", type=int, help="Graine des incidents.")
    args = parser.parse_args()

    rejeu = args.journee is not None
    if bool(args.debut) != bool(args.fin):
        parser.error("--debut et --fin doivent être utilisés ensemble.")

    parametres = [("token", os.environ["JETON"])]
    if rejeu:
        parametres.append(("day", args.journee))
        if args.debut:
            parametres.extend([("from", args.debut), ("to", args.fin)])
        parametres.append(("speed", args.vitesse))
        if args.incidents:
            parametres.append(("incidents", args.incidents))
        if args.graine is not None:
            parametres.append(("seed", args.graine))

    if args.bbox:
        parametres.append(("bbox", args.bbox))
    else:
        with open(args.filtre, encoding="utf-8") as fichier_filtre:
            parametres.extend(
                parse_qsl(fichier_filtre.read().strip(), keep_blank_values=True)
            )
    adresse = urljoin("wss://ais.nordoc.info/", args.adresse)
    url = f"{adresse}?{urlencode(parametres)}"
    producteur = Producer({
        "bootstrap.servers": "localhost:9092,localhost:9094,localhost:9096",
        "acks": "all",
        "enable.idempotence": True,
        "compression.type": "lz4",
        "linger.ms": 5,
    })

    try:
        with open(args.journal, "a", encoding="utf-8") as journal:
            while True:
                try:
                    # Une seule connexion active, refermée avant toute reconnexion.
                    with connect(url, close_timeout=5) as websocket:
                        while True:
                            # Le délai de réception permet de traiter les callbacks au repos.
                            producteur.poll(0)
                            try:
                                texte = websocket.recv(timeout=1, decode=True)
                            except TimeoutError:
                                continue

                            donnees = json.loads(texte)
                            journal.write(f"{donnees['gw_seq']}\n")
                            journal.flush()

                            # Le JSON est lu pour la clé, mais envoyé sans réécriture.
                            while True:
                                try:
                                    producteur.produce(
                                        args.topic,
                                        key=str(donnees["MetaData"]["MMSI"]),
                                        value=texte,
                                        on_delivery=livraison,
                                    )
                                    break
                                except BufferError:
                                    producteur.poll(1)
                except (OSError, WebSocketException, TimeoutError) as erreur:
                    if (
                        rejeu
                        and isinstance(erreur, ConnectionClosedOK)
                        and erreur.rcvd is not None
                        and erreur.rcvd.code == 1000
                    ):
                        print("Fin normale du rejeu.")
                        break
                    print("Flux interrompu : reconnexion dans 2 secondes.")
                    time.sleep(2)
    except KeyboardInterrupt:
        print("Arrêt du producteur.")
    finally:
        # L'attente des dernières livraisons reste bornée.
        restants = producteur.flush(10)
        if restants:
            print(f"{restants} message(s) Kafka non livré(s).")


if __name__ == "__main__":
    main()

