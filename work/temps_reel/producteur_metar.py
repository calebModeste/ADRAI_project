import argparse
import json
import sys
import time
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

sys.path.append("/home/jovyan/work")
from config import KAFKA, VILLES

# observations METAR des aeroports, API de la NOAA (aviationweather.gov)
API = "https://aviationweather.gov/api/data/metar"

parser = argparse.ArgumentParser()
parser.add_argument("--intervalle", type=int, default=300, help="secondes entre deux appels")
args = parser.parse_args()

admin = KafkaAdminClient(bootstrap_servers=KAFKA)
try:
    admin.create_topics([NewTopic("metar", num_partitions=4, replication_factor=1)])
except TopicAlreadyExistsError:
    pass
admin.close()

producer = KafkaProducer(
    bootstrap_servers=KAFKA,
    key_serializer=lambda k: k.encode(),
    value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode(),
)

ville_de = {s["metar"]: v for v, s in VILLES.items()}
deja_vu = {}

while True:
    try:
        rep = requests.get(API, params={"ids": ",".join(ville_de), "format": "json", "hours": 3}, timeout=30)
        obs = rep.json()
    except Exception as e:
        print("erreur API :", e, flush=True)
        obs = []

    # la plus ancienne d'abord, et seulement les nouvelles
    for o in sorted(obs, key=lambda o: o["obsTime"]):
        code = o["icaoId"]
        if o["obsTime"] <= deja_vu.get(code, 0):
            continue
        deja_vu[code] = o["obsTime"]
        message = {
            "ville": ville_de[code],
            "station": code,
            "heure": datetime.fromtimestamp(o["obsTime"], timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "temp": o.get("temp"),
            "point_rosee": o.get("dewp"),
            "vent_kt": o.get("wspd"),
            "rafale_kt": o.get("wgst"),
            "direction": o.get("wdir") if isinstance(o.get("wdir"), int) else None,
            "pression": o.get("altim"),
            "temps": o.get("wxString", ""),
            "brut": o.get("rawOb"),
        }
        producer.send("metar", key=message["ville"], value=message)
        print(message["ville"], message["heure"], message["temp"], "C", message["temps"], flush=True)

    producer.flush()
    time.sleep(args.intervalle)
