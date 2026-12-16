"""Dashboard global ADRAI : prix immobiliers, prime d'assurance estimée, croisement météo, carte de France.

Lit les résultats des jobs Spark directement dans HDFS (Parquet, via WebHDFS). Aucune donnée individuelle
n'est servie : seulement des agrégats par commune, département, ville, mois ou année.

Mode (ADRAI_MODE, fichier .env) :
    test : résultats de /data/processed (4 villes de l'étude) ;
    prod : résultats de /data/processed/france (toutes les communes).
Dans les deux modes, la partie "étude" (météo × prix × prime) porte sur les villes de data/ref/villes.csv.

Routes :
    /api/donnees                     étude : 4 villes (prix, prime, croisement météo), contrôles
    /api/france/departements         contours + prix par département et par année
    /api/france/departement/<dep>    contours + prix par commune et par année d'un département
    /api/france/recherche?q=…        communes dont le nom commence par / contient q
    /api/france/commune/<code>       série de prix d'une commune, comparée à son département

Lancement (conteneur jupyter) : sh scripts/run_jobs.sh dashboard  ->  http://localhost:8051
La météo en temps réel (Kafka) reste sur le dashboard de la partie météo : http://localhost:8050
"""
import csv
import io
import json
import math
import os
import sys
import time
import unicodedata
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from hdfs import InsecureClient

os.environ.setdefault("TZ", "Europe/Paris")   # heure affichée : celle de la France, pas l'UTC du conteneur
time.tzset()
MODE = os.environ.get("ADRAI_MODE", "test").strip().lower()
WEBHDFS = os.environ.get("WEBHDFS_URL", "http://namenode:9870")
PORT = int(os.environ.get("DASHBOARD_PORT", "8051"))
PROCESSED = "/data/processed" + ("/france" if MODE == "prod" else "")
VILLES_ETUDE = "/data/ref/villes.csv"
DOSSIER = Path(__file__).parent
CACHE_S = 300
VENTES_MIN_CONTROLE = 50   # même seuil que src/controle/qualite.py

ETUDE = {   # tables de l'étude, filtrées sur les villes de l'étude (colonne code_commune_ville) si besoin
    "prix_annuel": ("dvfplus/prix_m2_ville_annee", True),
    "communes": ("dvfplus/prix_m2_commune_annee", True),
    "assurance": ("assurance/prix_assurance_ville_annee", True),
    "ville_annee": ("croisement/ville_annee", False),
    "mensuel": ("croisement/prix_mensuel_meteo", False),
    "episodes": ("croisement/episodes_prix", False),
    "correlations": ("croisement/correlations", False),
    "effet": ("croisement/effet_episodes", False),
}

client = InsecureClient(WEBHDFS, user="root")
cache = {}


def memo(cle, fn):
    if cle not in cache or time.time() - cache[cle][0] > CACHE_S:
        cache[cle] = (time.time(), fn())
    return cache[cle][1]


def propre(v):
    if isinstance(v, float) and math.isnan(v):
        return None
    return v


def lignes(table):
    return [{k: propre(v) for k, v in l.items()} for l in table.to_pylist()]


def lire_table(nom):
    """Table Parquet écrite par Spark (un dossier de part-*.parquet), lue en entier via WebHDFS."""
    def lire():
        dossier = f"{PROCESSED}/{nom}"
        morceaux = []
        for f in sorted(client.list(dossier)):
            if f.endswith(".parquet"):
                with client.read(f"{dossier}/{f}") as r:
                    morceaux.append(pq.read_table(io.BytesIO(r.read())))
        return pa.concat_tables(morceaux) if morceaux else None
    return memo(("table", nom), lire)


def filtrer(table, col, valeurs):
    return table.filter(pc.is_in(table[col], value_set=pa.array(list(valeurs), type=table.schema.field(col).type)))


def villes_etude():
    def lire():
        with client.read(VILLES_ETUDE, encoding="utf-8") as r:
            return list(csv.DictReader(r))
    return memo("villes_etude", lire)


def lire_stations():
    """Stations météo de la partie météo (work/config.py, lu sans modification)."""
    try:
        sys.path.append("/home/jovyan/work")
        from config import VILLES
        return [{"ville": v, "station": s["station"], "lat": s["lat"], "lon": s["lon"]} for v, s in VILLES.items()]
    except Exception:
        return []


def ecart_moyen(table, col):
    if table is None:
        return None
    t = table.filter(pc.greater_equal(table["ventes"], VENTES_MIN_CONTROLE))
    vals = [abs(v) for v in t[col].to_pylist() if v is not None]
    return round(sum(vals) / len(vals), 2) if vals else None


def donnees_etude():
    out, absents = {}, []
    codes = {v["code_commune_ville"] for v in villes_etude()}
    for cle, (nom, filtre) in ETUDE.items():
        try:
            t = lire_table(nom)
            out[cle] = lignes(filtrer(t, "code_commune_ville", codes) if filtre else t)
        except Exception as e:
            out[cle] = None
            absents.append(f"{nom} ({type(e).__name__})")
    out["stations"] = lire_stations()
    out["villes_etude"] = villes_etude()
    controle = {}
    for cle, nom, col in [("ecart_terralyse_pct", "dvf/controle_terralyse", "ecart_pct"),
                          ("ecart_dvf_etalab_pct", "dvfplus/controle", "ecart_dvf_etalab_pct")]:
        try:
            controle[cle] = ecart_moyen(lire_table(nom), col)
        except Exception:
            controle[cle] = None
    try:
        dep = lire_table("dvfplus/prix_m2_departement_annee")
        controle["ventes_total"] = sum(v or 0 for v, a in zip(dep["ventes"].to_pylist(), dep["annee"].to_pylist()) if a <= 2025)
    except Exception:
        controle["ventes_total"] = None
    out["controle"] = controle
    out["meta"] = {"mode": MODE, "lu_le": time.strftime("%d/%m/%Y %H:%M"), "source": f"{WEBHDFS} {PROCESSED}",
                   "absents": absents}
    return out


def collection(table, proprietes):
    """FeatureCollection GeoJSON assemblée sans relire les géométries (déjà en texte GeoJSON)."""
    morceaux = []
    for l in table.select([*proprietes, "geometrie"]).to_pylist():
        props = json.dumps({k: l[k] for k in proprietes}, ensure_ascii=False)
        morceaux.append(f'{{"type":"Feature","properties":{props},"geometry":{l["geometrie"]}}}')
    return '{"type":"FeatureCollection","features":[' + ",".join(morceaux) + "]}"


def france_departements():
    contours = lire_table("referentiel/contours_departements")
    prix = lire_table("dvfplus/prix_m2_departement_annee")
    return ('{"contours":' + collection(contours, ["code_departement", "nom_departement"])
            + ',"prix":' + json.dumps(lignes(prix), ensure_ascii=False) + "}")


def france_departement(dep):
    contours = filtrer(lire_table("referentiel/contours_communes"), "code_departement", [dep])
    prix = filtrer(lire_table("dvfplus/prix_m2_commune_annee"), "code_departement", [dep])
    return ('{"contours":' + collection(contours, ["code_insee", "nom"])
            + ',"prix":' + json.dumps(lignes(prix), ensure_ascii=False) + "}")


def sans_accents(s):
    return "".join(c for c in unicodedata.normalize("NFD", s or "") if unicodedata.category(c) != "Mn").lower()


def index_communes():
    """Communes ayant au moins un prix, plus Paris, Lyon, Marseille entières, pour la recherche."""
    def construire():
        deps = {l["code_departement"]: l["nom_departement"] for l in lignes(lire_table("referentiel/departements"))}
        zones = {}

        def ajouter(code, nom, dep, ventes):
            if not nom:
                return
            z = zones.setdefault(code, {"code_insee": code, "nom": nom, "code_departement": dep,
                                        "nom_departement": deps.get(dep), "cle": sans_accents(nom), "poids": 0})
            z["poids"] += ventes or 0

        for l in lire_table("dvfplus/prix_m2_commune_annee").select(["code_insee", "nom", "code_departement", "ventes"]).to_pylist():
            ajouter(l["code_insee"], l["nom"], l["code_departement"], l["ventes"])
        for l in lire_table("dvfplus/prix_m2_ville_annee").select(["code_commune_ville", "ville", "code_departement", "ventes"]).to_pylist():
            if l["code_commune_ville"] not in zones or zones[l["code_commune_ville"]]["nom"] == l["ville"]:
                ajouter(l["code_commune_ville"], l["ville"], l["code_departement"], 0 if l["code_commune_ville"] in zones else l["ventes"])
        # les communes où l'on vend le plus d'abord (Nantes avant Nant)
        return sorted(zones.values(), key=lambda z: -z["poids"])
    return memo("index_communes", construire)


def recherche(q):
    q = sans_accents(q).strip()
    if len(q) < 2:
        return []
    exact = [l for l in index_communes() if l["cle"] == q]
    debut = [l for l in index_communes() if l["cle"].startswith(q) and l["cle"] != q]
    dedans = [l for l in index_communes() if q in l["cle"] and not l["cle"].startswith(q)]
    return [{k: v for k, v in l.items() if k not in ("cle", "poids")} for l in (exact + debut + dedans)[:12]]


def commune(code):
    """Tout ce qu'il faut pour adapter le dashboard à une commune (ou à Paris / Lyon / Marseille entières)."""
    prix = lignes(filtrer(lire_table("dvfplus/prix_m2_commune_annee"), "code_insee", [code]))
    niveau = "commune"
    if not prix:   # Paris, Lyon, Marseille : la ville entière (ses arrondissements sont des communes à part)
        prix = lignes(filtrer(lire_table("dvfplus/prix_m2_ville_annee"), "code_commune_ville", [code]))
        niveau = "ville"
        for l in prix:
            l["nom"] = l["ville"]
    if not prix:
        return None
    p0 = prix[0]
    dep, ville = p0["code_departement"], p0.get("code_commune_ville")
    noms_dep = {l["code_departement"]: l["nom_departement"] for l in lignes(lire_table("referentiel/departements"))}
    etude = {v["code_commune_ville"]: v["ville"] for v in villes_etude()}

    rangs = {}
    if niveau == "commune":
        du_dep = filtrer(lire_table("dvfplus/prix_m2_commune_annee"), "code_departement", [dep])
        du_dep = du_dep.select(["annee", "prix_m2_median"]).to_pylist()
        for a in {l["annee"] for l in prix}:
            valeurs = sorted((l["prix_m2_median"] for l in du_dep if l["annee"] == a and l["prix_m2_median"] is not None), reverse=True)
            mien = next((l["prix_m2_median"] for l in prix if l["annee"] == a), None)
            if mien is not None:
                rangs[a] = {"rang": valeurs.index(mien) + 1, "sur": len(valeurs)}
    try:
        mensuel = filtrer(lire_table("stats_dvf/prix_mensuel_commune"), "code_insee", [code]).select(
            ["annee_mois", "nb_ventes_apt_maison", "med_prix_m2_apt_maison", "med_prix_m2_appartement", "med_prix_m2_maison"])
        mensuel = sorted(lignes(mensuel), key=lambda l: l["annee_mois"])
    except Exception:
        mensuel = []
    prime = lignes(filtrer(lire_table("assurance/prix_assurance_ville_annee"), "code_commune_ville", [ville])) if ville else []
    return {
        "zone": {"code": code, "nom": p0["nom"], "niveau": niveau, "code_departement": dep,
                 "nom_departement": noms_dep.get(dep), "code_commune_ville": ville, "etude": etude.get(ville)},
        "prix": prix,
        "departement": lignes(filtrer(lire_table("dvfplus/prix_m2_departement_annee"), "code_departement", [dep])),
        "france": lignes(lire_table("dvfplus/prix_m2_france_annee")),
        "mensuel": mensuel, "rangs": rangs, "nom_departement": noms_dep.get(dep),
        "prime": [{"annee": l["annee"], "prime_estimee_eur": l["prime_estimee_eur"]} for l in prime
                  if l.get("prime_estimee_eur") is not None],
    }


class Handler(BaseHTTPRequestHandler):
    def envoyer(self, code, corps, type_="application/json"):
        corps = corps.encode() if isinstance(corps, str) else corps
        self.send_response(code)
        self.send_header("Content-Type", f"{type_}; charset=utf-8")
        self.send_header("Content-Length", str(len(corps)))
        self.end_headers()
        self.wfile.write(corps)

    def json(self, obj):
        self.envoyer(200, obj if isinstance(obj, str) else json.dumps(obj, ensure_ascii=False))

    def do_GET(self):
        url = urlparse(self.path)
        chemin, params = url.path, parse_qs(url.query)
        try:
            if chemin in ("/", "/index.html"):
                return self.envoyer(200, (DOSSIER / "index.html").read_bytes(), "text/html")
            if chemin == "/api/sante":
                return self.json({"ok": True, "mode": MODE})
            if chemin == "/api/donnees":
                return self.json(memo("etude", donnees_etude))
            if chemin == "/api/france/departements":
                return self.json(memo("departements", france_departements))
            if chemin.startswith("/api/france/departement/"):
                dep = chemin.rsplit("/", 1)[1]
                return self.json(memo(("departement", dep), lambda: france_departement(dep)))
            if chemin == "/api/france/recherche":
                return self.json(recherche(params.get("q", [""])[0]))
            if chemin.startswith("/api/france/commune/"):
                c = commune(chemin.rsplit("/", 1)[1])
                return self.json(c) if c else self.envoyer(404, '{"erreur": "commune sans prix"}')
            self.envoyer(404, '{"erreur": "inconnu"}')
        except Exception as e:
            self.envoyer(500, json.dumps({"erreur": f"{type(e).__name__}: {e}"}))

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    print(f"dashboard ADRAI (mode {MODE}) sur http://localhost:{PORT}", flush=True)
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
