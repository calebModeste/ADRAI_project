import json
import sys
import threading
import time
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from kafka import KafkaConsumer

sys.path.append("/home/jovyan/work")
from config import KAFKA, RESULTATS, SEUILS_CANICULE, VILLES, hdfs

DOSSIER = Path(__file__).parent
client = hdfs()
cache = {}

# temps reel : on garde en memoire ce qui arrive dans kafka
derniere_obs = {}
alertes = deque(maxlen=200)


def ecouter_kafka():
    while True:
        try:
            consumer = KafkaConsumer("metar", "alertes", bootstrap_servers=KAFKA,
                                     auto_offset_reset="earliest",
                                     value_deserializer=lambda v: json.loads(v))
            for m in consumer:
                if m.topic == "metar":
                    derniere_obs[m.value["ville"]] = m.value
                else:
                    alertes.appendleft(m.value)
        except Exception as e:
            print("kafka pas pret :", e, flush=True)
            time.sleep(10)


def lire_resultat(nom):
    # fichiers json ecrits par spark (agregats.py), relus au plus toutes les 60 s
    if nom in cache and time.time() - cache[nom][0] < 60:
        return cache[nom][1]
    dossier = f"{RESULTATS}/dashboard/{nom}"
    lignes = []
    for f in client.list(dossier):
        if f.startswith("part-"):
            with client.read(f"{dossier}/{f}", encoding="utf-8") as r:
                lignes += [json.loads(l) for l in r.read().splitlines() if l.strip()]
    cache[nom] = (time.time(), lignes)
    return lignes


RESULTATS_OK = {"bilan", "par_annee", "par_mois", "top_episodes", "climat_annuel", "horaire",
                "jours_risque", "serie", "jours_canicule"}


class Handler(BaseHTTPRequestHandler):
    def envoyer(self, code, corps, type_="application/json"):
        corps = corps.encode() if isinstance(corps, str) else corps
        self.send_response(code)
        self.send_header("Content-Type", f"{type_}; charset=utf-8")
        self.send_header("Content-Length", str(len(corps)))
        self.end_headers()
        self.wfile.write(corps)

    def do_GET(self):
        chemin = self.path.split("?")[0]
        try:
            if chemin in ("/", "/index.html"):
                return self.envoyer(200, (DOSSIER / "index.html").read_bytes(), "text/html")
            if chemin == "/api/villes":
                return self.envoyer(200, json.dumps({
                    v: {**s, "seuils": SEUILS_CANICULE[v]} for v, s in VILLES.items()}))
            if chemin == "/api/temps-reel":
                return self.envoyer(200, json.dumps({"obs": derniere_obs, "alertes": list(alertes)[:50]}))
            nom = chemin.removeprefix("/api/")
            if nom in RESULTATS_OK:
                return self.envoyer(200, json.dumps(lire_resultat(nom)))
            self.envoyer(404, '{"erreur": "inconnu"}')
        except Exception as e:
            self.envoyer(500, json.dumps({"erreur": str(e)}))

    def log_message(self, *args):
        pass


threading.Thread(target=ecouter_kafka, daemon=True).start()
print("dashboard sur http://localhost:8050")
ThreadingHTTPServer(("0.0.0.0", 8050), Handler).serve_forever()
