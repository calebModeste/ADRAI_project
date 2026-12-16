"""Dashboard global ADRAI : prix immobiliers, prime d'assurance estimée, croisement météo, carte.

Lit les résultats des jobs Spark directement dans HDFS (Parquet, via WebHDFS) et les contours des
communes (/data/raw/contours, téléchargés par init.sh). Aucune donnée individuelle n'est servie :
seulement des agrégats par ville, arrondissement, mois ou année.

Lancement (conteneur jupyter) : sh scripts/run_jobs.sh dashboard  ->  http://localhost:8051
La météo en temps réel (Kafka) reste sur le dashboard de la partie météo : http://localhost:8050
"""
import io
import json
import math
import os
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pyarrow.parquet as pq
from hdfs import InsecureClient

WEBHDFS = os.environ.get("WEBHDFS_URL", "http://namenode:9870")
PORT = int(os.environ.get("DASHBOARD_PORT", "8051"))
PROCESSED = "/data/processed"
CONTOURS = "/data/raw/contours"
DOSSIER = Path(__file__).parent
CACHE_S = 60

TABLES = {
    "prix_annuel": "dvfplus/prix_m2_ville_annee",
    "communes": "dvfplus/prix_m2_commune_annee",
    "assurance": "assurance/prix_assurance_ville_annee",
    "ville_annee": "croisement/ville_annee",
    "mensuel": "croisement/prix_mensuel_meteo",
    "episodes": "croisement/episodes_prix",
    "correlations": "croisement/correlations",
    "effet": "croisement/effet_episodes",
    "controle_terralyse": "dvf/controle_terralyse",
    "controle_dvfplus": "dvfplus/controle",
}

client = InsecureClient(WEBHDFS, user="root")
cache = {}


def propre(v):
    """Valeur JSON : NaN -> null, numpy -> python."""
    if hasattr(v, "item"):
        v = v.item()
    if isinstance(v, float) and math.isnan(v):
        return None
    return v


def lire_parquet(nom):
    dossier = f"{PROCESSED}/{nom}"
    tables = []
    for f in sorted(client.list(dossier)):
        if f.endswith(".parquet"):
            with client.read(f"{dossier}/{f}") as r:
                tables.append(pq.read_table(io.BytesIO(r.read())))
    if not tables:
        return []
    lignes = []
    for t in tables:
        lignes += t.to_pylist()
    return [{k: propre(v) for k, v in l.items()} for l in lignes]


def lire_contours():
    features = []
    for f in sorted(client.list(CONTOURS)):
        if f.endswith(".geojson"):
            with client.read(f"{CONTOURS}/{f}", encoding="utf-8") as r:
                features.append(json.loads(r.read()))
    return {"type": "FeatureCollection", "features": features}


def lire_stations():
    """Stations météo de la partie météo (work/config.py, lu sans modification)."""
    try:
        sys.path.append("/home/jovyan/work")
        from config import VILLES
        return [{"ville": v, "station": s["station"], "lat": s["lat"], "lon": s["lon"]} for v, s in VILLES.items()]
    except Exception:
        return []


def ecart_moyen(lignes, col):
    vals = [abs(l[col]) for l in lignes if l.get(col) is not None]
    return round(sum(vals) / len(vals), 2) if vals else None


def donnees():
    if "tout" in cache and time.time() - cache["tout"][0] < CACHE_S:
        return cache["tout"][1]
    out, absents = {}, []
    for cle, nom in TABLES.items():
        try:
            out[cle] = lire_parquet(nom)
        except Exception as e:
            out[cle] = None
            absents.append(f"{nom} ({type(e).__name__})")
    try:
        out["contours"] = lire_contours()
    except Exception as e:
        out["contours"] = None
        absents.append(f"contours ({type(e).__name__})")
    out["stations"] = lire_stations()

    # contrôles : résumés seulement
    ct, cd = out.pop("controle_terralyse"), out.pop("controle_dvfplus")
    out["controle"] = {
        "ecart_terralyse_pct": ecart_moyen(ct or [], "ecart_pct"),
        "ecart_dvf_etalab_pct": ecart_moyen(cd or [], "ecart_dvf_etalab_pct"),
    }
    out["meta"] = {"lu_le": time.strftime("%d/%m/%Y %H:%M"), "source": f"{WEBHDFS} {PROCESSED}",
                   "absents": absents}
    cache["tout"] = (time.time(), out)
    return out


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
            if chemin == "/api/donnees":
                return self.envoyer(200, json.dumps(donnees(), ensure_ascii=False))
            if chemin == "/api/sante":
                return self.envoyer(200, '{"ok": true}')
            self.envoyer(404, '{"erreur": "inconnu"}')
        except Exception as e:
            self.envoyer(500, json.dumps({"erreur": str(e)}))

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    print(f"dashboard ADRAI sur http://localhost:{PORT}", flush=True)
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
