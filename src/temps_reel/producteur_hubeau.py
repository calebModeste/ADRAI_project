"""Producteur Kafka temps réel : hauteurs d'eau des cours d'eau (Hub'Eau hydrométrie, Vigicrues / SCHAPI).

Toutes les --intervalle secondes, interroge l'API Hub'Eau pour les stations en service du périmètre
(mode test : départements des 4 villes ; prod : toute la France) et envoie chaque nouvelle mesure de hauteur
dans le topic Kafka "hubeau_hauteurs" (clé = code de la station). Au démarrage, reprend les 24 dernières heures
pour que l'indicateur de montée des eaux soit calculable tout de suite.

Source : https://hubeau.eaufrance.fr/page/api-hydrometrie (données mises à jour toutes les 5 à 60 min,
conservées 30 jours par l'API). Licence Ouverte Etalab.

Lancé par : sh scripts/run_jobs.sh temps_reel   (en tâche de fond dans le conteneur jupyter)
"""

import argparse
import json
import os
import time
from datetime import datetime, timedelta, timezone

import requests
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

API = "https://hubeau.eaufrance.fr/api/v2/hydrometrie"
TOPIC = "hubeau_hauteurs"
KAFKA = os.environ.get("KAFKA", "kafka:9092")
DEPARTEMENTS_TEST = ("31", "34", "35", "75")   # aligné avec commun.DEPARTEMENTS_TEST
LOT = 50                                         # stations par appel (longueur d'URL raisonnable)
CHAMPS_STATION = ("code_station,libelle_station,code_commune_station,libelle_commune,libelle_cours_eau,"
                  "code_departement,latitude_station,longitude_station")

parser = argparse.ArgumentParser()
parser.add_argument("--intervalle", type=int, default=600, help="secondes entre deux interrogations")
parser.add_argument("--historique", type=int, default=24, help="heures reprises au démarrage")
args = parser.parse_args()
PROD = os.environ.get("ADRAI_MODE", "test").strip().lower() == "prod"


def pages(url, params):
    """Parcourt une réponse Hub'Eau paginée (lien "next" du corps JSON)."""
    while url:
        rep = requests.get(url, params=params, timeout=60)
        rep.raise_for_status()
        corps = rep.json()
        yield from corps.get("data", [])
        url, params = corps.get("next"), None


def stations():
    params = {"en_service": "true", "size": 1000, "fields": CHAMPS_STATION}
    if not PROD:
        params["code_departement"] = ",".join(DEPARTEMENTS_TEST)
    return {s["code_station"]: s for s in pages(f"{API}/referentiel/stations", params)}


def iso(d):
    return d.strftime("%Y-%m-%dT%H:%M:%SZ")


admin = KafkaAdminClient(bootstrap_servers=KAFKA)
try:
    admin.create_topics([NewTopic(TOPIC, num_partitions=4, replication_factor=1)])
except TopicAlreadyExistsError:
    pass
admin.close()

producer = KafkaProducer(
    bootstrap_servers=KAFKA,
    key_serializer=lambda k: k.encode(),
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode(),
)

referentiel = stations()
codes = sorted(referentiel)
print(f"[hubeau] {len(codes)} stations en service ({'France' if PROD else ', '.join(DEPARTEMENTS_TEST)})", flush=True)
deja_vu = {}                                                       # station -> date de la dernière mesure envoyée
depuis = datetime.now(timezone.utc) - timedelta(hours=args.historique)

while True:
    debut_cycle = datetime.now(timezone.utc)
    envoyes = 0
    for i in range(0, len(codes), LOT):
        lot = codes[i:i + LOT]
        params = {"code_entite": ",".join(lot), "grandeur_hydro": "H", "date_debut_obs": iso(depuis),
                  "sort": "asc", "size": 5000, "fields": "code_station,date_obs,resultat_obs"}
        try:
            for o in pages(f"{API}/observations_tr", params):
                code, date = o.get("code_station"), o.get("date_obs")
                if code not in referentiel or o.get("resultat_obs") is None or date <= deja_vu.get(code, ""):
                    continue
                deja_vu[code] = date
                s = referentiel[code]
                producer.send(TOPIC, key=code, value={
                    "code_station": code,
                    "station": s.get("libelle_station"),
                    "cours_eau": s.get("libelle_cours_eau"),
                    "code_commune": s.get("code_commune_station"),
                    "commune": s.get("libelle_commune"),
                    "code_departement": s.get("code_departement"),
                    "latitude": s.get("latitude_station"),
                    "longitude": s.get("longitude_station"),
                    "date_obs": date,
                    "hauteur_mm": o["resultat_obs"],
                })
                envoyes += 1
        except Exception as e:                                       # l'API peut être lente : on réessaiera
            print(f"[hubeau] erreur sur le lot {i // LOT} : {e}", flush=True)
    producer.flush()
    print(f"[hubeau] {iso(debut_cycle)} : {envoyes} mesures envoyées", flush=True)
    depuis = debut_cycle - timedelta(hours=2)                       # mesures publiées en retard
    time.sleep(args.intervalle)
