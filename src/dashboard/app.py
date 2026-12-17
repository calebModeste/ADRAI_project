"""Bien Placé (application) et tableau de bord ADRAI : où acheter en France ?

Deux pages servies par le même serveur :
    /                   Bien Placé : recherche d'une commune, fiche en langage clair, points d'attention, comparateur
    /tableau-de-bord    tableau de bord détaillé : carte, graphiques, contrôles (page secondaire)

Lit les résultats des jobs Spark directement dans HDFS (Parquet, via WebHDFS). Aucune donnée individuelle
n'est servie : seulement des agrégats par commune, département, ville, mois ou année.

Mode (ADRAI_MODE, fichier .env) :
    test : résultats de /data/processed (4 villes de l'étude, data/ref/villes.csv) ;
    prod : résultats de /data/processed/france (toutes les communes).
Vue d'accueil du tableau de bord : les 4 villes de data/ref/villes.csv en test, les 7 plus grandes villes en prod (Strasbourg exclue : pas de DVF).

Routes :
    /api/app/fiche/<code>            fiche Bien Placé : indicateurs, position parmi les communes, prix, crues
    /api/donnees                     accueil : villes de référence (prix, synthèse, taxe, Cat Nat, DPE), contrôles
    /api/france/departements         contours + prix par département et par année + synthèse par département
    /api/france/departement/<dep>    contours + prix par commune et par année + synthèse par commune d'un département
    /api/france/recherche?q=…        communes dont le nom commence par / contient q
    /api/france/commune/<code>       fiche d'une commune : prix, synthèse, taxe, loyers, DPE, Cat Nat
    /api/crues                       état des cours d'eau (temps réel, Hub'Eau -> Kafka -> Spark Streaming)

Lancement (conteneur jupyter) : sh scripts/run_jobs.sh dashboard  ->  http://localhost:8051
                                                                 (tableau de bord : http://localhost:8051/tableau-de-bord)
La partie météo (NOAA, Kafka METAR) garde son propre dashboard : http://localhost:8050
"""
import csv
import datetime
import io
import json
import math
import os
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
CACHE_TEMPS_REEL_S = 60
VENTES_MIN_CONTROLE = 50   # même seuil que src/controle/qualite.py

ETUDE = {   # tables de l'accueil, filtrées sur les villes de l'étude : (table, colonne du filtre)
    "prix_annuel": ("dvfplus/prix_m2_ville_annee", "code_commune_ville"),
    "communes": ("dvfplus/prix_m2_commune_annee", "code_commune_ville"),
    "synthese": ("synthese/communes", "code_insee"),          # villes entières (75056…) et arrondissements
    "taxe": ("fiscalite/taxe_fonciere_commune", "code_insee"),
    "catnat": ("risques/catnat_commune_annee", "code_insee"),
    "mensuel": ("stats_dvf/prix_mensuel_commune", "code_insee"),
    "dpe": ("dpe/dpe_commune", "code_insee"),
}

client = InsecureClient(WEBHDFS, user="root")
cache = {}


def memo(cle, fn, cache_s=CACHE_S):
    if cle not in cache or time.time() - cache[cle][0] > cache_s:
        cache[cle] = (time.time(), fn())
    return cache[cle][1]


def propre(v):
    if isinstance(v, float) and math.isnan(v):
        return None
    if isinstance(v, (datetime.date, datetime.datetime)):
        return v.isoformat()
    return v


# Affichage : rien avant 2022 (séries annuelles "annee" et mensuelles "annee_mois")
AFFICHAGE_DEPUIS = 2022


def affiche(l):
    a, m = l.get("annee"), l.get("annee_mois")
    return not (isinstance(a, int) and a < AFFICHAGE_DEPUIS) and not (isinstance(m, str) and m[:4] < str(AFFICHAGE_DEPUIS))


def lignes(table):
    return [{k: propre(v) for k, v in l.items()} for l in table.to_pylist() if affiche(l)]


def lire_table(nom, cache_s=CACHE_S):
    """Table Parquet écrite par Spark (un dossier de part-*.parquet), lue en entier via WebHDFS."""
    def lire():
        dossier = f"{PROCESSED}/{nom}"
        morceaux = []
        for f in sorted(client.list(dossier)):
            if f.endswith(".parquet"):
                with client.read(f"{dossier}/{f}") as r:
                    morceaux.append(pq.read_table(io.BytesIO(r.read())))
        return pa.concat_tables(morceaux) if morceaux else None
    return memo(("table", nom), lire, cache_s)


def filtrer(table, col, valeurs):
    return table.filter(pc.is_in(table[col], value_set=pa.array(list(valeurs), type=table.schema.field(col).type)))


# Villes de référence de la vue d'accueil du tableau de bord. Test : celles de data/ref/villes.csv.
# Prod : les 8 communes les plus peuplées (recensement 2022) ; 8 = nombre de couleurs distinctes d'un graphique.
# Strasbourg (67482) retirée : l'Alsace-Moselle n'est pas dans DVF, pas de prix à montrer
GRANDES_VILLES = ["75056", "13055", "69123", "31555", "06088", "44109", "34172"]


def villes_etude():
    def lire():
        if MODE == "prod":
            t = lignes(filtrer(lire_table("referentiel/communes"), "code_commune_ville", GRANDES_VILLES))
            return sorted(t, key=lambda l: (GRANDES_VILLES.index(l["code_commune_ville"]), l["code_insee"]))
        with client.read(VILLES_ETUDE, encoding="utf-8") as r:
            return list(csv.DictReader(r))
    return memo("villes_etude", lire)


dernier_etat_crues = {"stations": [], "maj": None}


def crues():
    """État des stations Hub'Eau (job temps réel). Vide si le flux n'a pas encore tourné.

    Spark Streaming réécrit la table à chaque micro-lot : lue pendant l'écriture, elle est vide ou absente.
    On garde alors le dernier état complet.
    """
    global dernier_etat_crues
    try:
        etat = lignes(lire_table("temps_reel/crues_stations", CACHE_TEMPS_REEL_S))
    except Exception:
        cache.pop(("table", "temps_reel/crues_stations"), None)
        return dernier_etat_crues
    if not etat:
        cache.pop(("table", "temps_reel/crues_stations"), None)
        return dernier_etat_crues
    for l in etat:
        if l.get("derniere_mesure") is not None:
            l["derniere_mesure"] = str(l["derniere_mesure"])[:16]
    dernier_etat_crues = {"stations": etat, "maj": max((l["derniere_mesure"] for l in etat if l.get("derniere_mesure")), default=None)}
    return dernier_etat_crues


def ligne(nom, col, valeur):
    try:
        l = lignes(filtrer(lire_table(nom), col, [valeur]))
        return l[0] if l else None
    except Exception:
        return None


def france_synthese():
    try:
        return (lignes(lire_table("synthese/france")) or [None])[0]
    except Exception:
        return None


def lignes_de(nom, col, valeurs):
    try:
        return lignes(filtrer(lire_table(nom), col, valeurs))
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
    zones = codes | {v["code_insee"] for v in villes_etude()}
    for cle, (nom, col) in ETUDE.items():
        try:
            out[cle] = lignes(filtrer(lire_table(nom), col, codes if col == "code_commune_ville" else zones))
        except Exception as e:
            out[cle] = None
            absents.append(f"{nom} ({type(e).__name__})")
    for cle, nom in (("synthese_france", "synthese/france"), ("synthese_departements", "synthese/departements")):
        try:
            out[cle] = lignes(lire_table(nom))
        except Exception as e:
            out[cle] = None
            absents.append(f"{nom} ({type(e).__name__})")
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
        controle["ventes_total"] = sum(v or 0 for v, a in zip(dep["ventes"].to_pylist(), dep["annee"].to_pylist()) if AFFICHAGE_DEPUIS <= a <= 2025)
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
    synthese = lignes(lire_table("synthese/departements"))
    return ('{"contours":' + collection(contours, ["code_departement", "nom_departement"])
            + ',"prix":' + json.dumps(lignes(prix), ensure_ascii=False)
            + ',"synthese":' + json.dumps(synthese, ensure_ascii=False) + "}")


def france_departement(dep):
    contours = filtrer(lire_table("referentiel/contours_communes"), "code_departement", [dep])
    prix = filtrer(lire_table("dvfplus/prix_m2_commune_annee"), "code_departement", [dep])
    synthese = lignes_de("synthese/communes", "code_departement", [dep])
    return ('{"contours":' + collection(contours, ["code_insee", "nom"])
            + ',"prix":' + json.dumps(lignes(prix), ensure_ascii=False)
            + ',"synthese":' + json.dumps([l for l in synthese if l["niveau"] == "commune"], ensure_ascii=False) + "}")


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
        try:   # communes sans prix publié (trop peu de ventes) : présentes dans la synthèse
            for l in lire_table("synthese/communes").select(["code_insee", "nom", "code_departement", "population_2022"]).to_pylist():
                if l["code_insee"] not in zones:
                    ajouter(l["code_insee"], l["nom"], l["code_departement"], 0)
                    zones[l["code_insee"]]["poids"] = (l["population_2022"] or 0) / 100
        except Exception:
            pass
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
    # sources publiées pour la ville entière seulement (taxe foncière de Paris…) : repli sur code_commune_ville
    codes = [code] + ([ville] if ville and ville != code else [])
    taxe = lignes_de("fiscalite/taxe_fonciere_commune", "code_insee", [code]) or lignes_de(
        "fiscalite/taxe_fonciere_commune", "code_insee", codes[1:])
    return {
        "zone": {"code": code, "nom": p0["nom"], "niveau": niveau, "code_departement": dep,
                 "nom_departement": noms_dep.get(dep), "code_commune_ville": ville, "etude": etude.get(ville)},
        "prix": prix,
        "departement": lignes(filtrer(lire_table("dvfplus/prix_m2_departement_annee"), "code_departement", [dep])),
        "france": lignes(lire_table("dvfplus/prix_m2_france_annee")),
        "mensuel": mensuel, "rangs": rangs, "nom_departement": noms_dep.get(dep),
        "fiche": ligne("synthese/communes", "code_insee", code),
        "fiche_departement": ligne("synthese/departements", "code_departement", dep),
        "fiche_france": france_synthese(),
        "taxe": sorted(taxe, key=lambda l: l["annee"]),
        "loyers": sorted(lignes_de("loyers/loyers_commune", "code_insee", [code]), key=lambda l: (l["annee"], l["type_logement"])),
        "dpe": ligne("dpe/dpe_commune", "code_insee", code),
        "catnat": lignes_de("risques/catnat_commune_annee", "code_insee", [code]),
    }


# Indicateurs de la fiche Bien Placé : position de la commune parmi toutes les communes (France, département)
INDICATEURS_APP = [
    "prix_m2", "prix_m2_appartement", "prix_m2_maison", "evol_prix_2022_2025_pct", "ventes_pour_1000_hab",
    "loyer_m2_appartement", "rendement_brut_appartement_pct", "rendement_brut_maison_pct",
    "taux_tfb_pct", "evol_tfb_2021_2025_pts", "taux_teom_pct", "part_fg_pct", "cout_energie_annuel_median_eur",
    "population_2022", "evol_pop_2016_2022_pct_an", "part_vacants_pct", "part_residences_secondaires_pct",
    "construction_pour_1000_hab", "arretes_catnat", "arretes_depuis_2015", "arretes_inondation_depuis_2015",
    "arretes_secheresse_depuis_2015", "part_ventes_argile_moyen_fort_pct", "part_maisons_argile_moyen_fort_pct",
]


def distributions():
    """Valeurs triées de chaque indicateur, sur les communes (pas les villes entières), France et par département."""
    def construire():
        t = lire_table("synthese/communes")
        t = t.filter(pc.equal(t["niveau"], "commune"))
        deps = t["code_departement"].to_pylist()
        out = {"france": {}, "dep": {}}
        for ind in INDICATEURS_APP:
            if ind not in t.column_names:
                continue
            vals = t[ind].to_pylist()
            out["france"][ind] = sorted(v for v in vals if v is not None)
            par_dep = {}
            for d, v in zip(deps, vals):
                if v is not None:
                    par_dep.setdefault(d, []).append(v)
            out["dep"][ind] = {d: sorted(v) for d, v in par_dep.items()}
        return out
    return memo("distributions", construire)


def position(valeurs, v):
    """Part des communes (en %) dont la valeur est strictement inférieure, et médiane."""
    if v is None or not valeurs:
        return None
    from bisect import bisect_left, bisect_right
    rang = (bisect_left(valeurs, v) + bisect_right(valeurs, v)) / 2   # ex aequo : au milieu
    return {"pct": round(rang * 100 / len(valeurs)), "mediane": valeurs[len(valeurs) // 2], "n": len(valeurs)}


def fiche_app(code):
    f = ligne("synthese/communes", "code_insee", code)
    if not f:
        return None
    dist = distributions()
    noms_dep = {l["code_departement"]: l["nom_departement"] for l in lignes(lire_table("referentiel/departements"))}
    dep = f["code_departement"]
    positions = {ind: {"france": position(dist["france"].get(ind, []), f.get(ind)),
                       "departement": position(dist["dep"].get(ind, {}).get(dep, []), f.get(ind))}
                 for ind in INDICATEURS_APP if f.get(ind) is not None}
    prix = lignes_de("dvfplus/prix_m2_commune_annee", "code_insee", [code]) if f["niveau"] == "commune" else \
        lignes_de("dvfplus/prix_m2_ville_annee", "code_commune_ville", [code])
    return {
        "mode": MODE, "fiche": f, "nom_departement": noms_dep.get(dep), "positions": positions,
        "communes_comparees": len(dist["france"].get("prix_m2", [])) or None,
        "prix": sorted(({"annee": l["annee"], "prix_m2": l["prix_m2_median"], "ventes": l["ventes"]} for l in prix),
                       key=lambda l: l["annee"]),
        "prix_departement": sorted(({"annee": l["annee"], "prix_m2": l["prix_m2_median"]} for l in
                                    lignes_de("dvfplus/prix_m2_departement_annee", "code_departement", [dep])), key=lambda l: l["annee"]),
        "prix_france": sorted(({"annee": l["annee"], "prix_m2": l["prix_m2_median"]} for l in
                               lignes(lire_table("dvfplus/prix_m2_france_annee"))), key=lambda l: l["annee"]),
        "taxe": sorted(({"annee": l["annee"], "taux_tfb_pct": l["taux_tfb_pct"]} for l in
                        lignes_de("fiscalite/taxe_fonciere_commune", "code_insee", [code])
                        or lignes_de("fiscalite/taxe_fonciere_commune", "code_insee", [f.get("code_commune_ville")])),
                       key=lambda l: l["annee"]),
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
                return self.envoyer(200, (DOSSIER / "bien_place.html").read_bytes(), "text/html")
            if chemin in ("/tableau-de-bord", "/tableau-de-bord/"):
                return self.envoyer(200, (DOSSIER / "tableau_de_bord.html").read_bytes(), "text/html")
            if chemin.startswith("/api/app/fiche/"):
                f = fiche_app(chemin.rsplit("/", 1)[1])
                return self.json(f) if f else self.envoyer(404, '{"erreur": "commune inconnue"}')
            if chemin == "/api/sante":
                return self.json({"ok": True, "mode": MODE})
            if chemin == "/api/donnees":
                return self.json(memo("etude", donnees_etude))
            if chemin == "/api/france/departements":
                return self.json(memo("departements", france_departements))
            if chemin.startswith("/api/france/departement/"):
                dep = chemin.rsplit("/", 1)[1]
                return self.json(memo(("departement", dep), lambda: france_departement(dep)))
            if chemin == "/api/crues":
                return self.json(crues())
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
