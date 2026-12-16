"""Contrôle qualité des résultats de la partie prix + assurance. À lancer après les autres jobs.

Chaque règle affiche OK ou ÉCHEC ; le job se termine en erreur (code 1) si une règle échoue,
ce qui fait échouer scripts/run_jobs.sh.
"""

import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # src/ : modules communs
from commun import lire_resultat, lire_villes, session  # noqa: E402
from prix.methode import PRIX_M2_MAX, PRIX_M2_MIN  # noqa: E402

# Seuils d'alerte des contrôles croisés (écart absolu moyen, en %)
ECART_MAX_TERRALYSE_PCT = 2.0
ECART_MAX_DVF_ETALAB_PCT = 1.0
ANNEES_DVFPLUS_COMPLETES = range(2014, 2026)

CLES = {
    "dvf/prix_m2_commune_annee": ["code_insee", "annee"],
    "dvf/prix_m2_ville_annee": ["code_commune_ville", "annee"],
    "dvf/controle_terralyse": ["code_insee", "annee"],
    "stats_dvf/prix_mensuel_commune": ["code_insee", "annee_mois"],
    "stats_dvf/prix_mensuel_section": ["code_section", "annee_mois"],
    "dvfplus/prix_m2_commune_annee": ["code_insee", "annee"],
    "dvfplus/prix_m2_ville_annee": ["code_commune_ville", "annee"],
    "dvfplus/controle": ["code_insee", "annee"],
    "dvfplus/ventes": ["idmutation"],
    "assurance/prix_assurance_ville_annee": ["code_commune_ville", "annee"],
    "croisement/ville_annee": ["ville", "annee"],
    "croisement/correlations": ["indicateur", "decalage"],
    "croisement/effet_episodes": ["type"],
    "croisement/prix_mensuel_meteo": ["ville", "annee_mois"],
}

echecs = []


def regle(nom, ok, detail=""):
    print(f"[qualite] {'OK    ' if ok else 'ÉCHEC '} {nom}{' : ' + str(detail) if detail else ''}")
    if not ok:
        echecs.append(nom)


def main():
    spark = session("controle-qualite")
    villes = lire_villes(spark)
    noms_villes = {r.ville for r in villes.select("ville").distinct().collect()}

    tables = {}
    for nom, cle in CLES.items():
        df = lire_resultat(spark, nom)
        tables[nom] = df
        n = df.count()
        regle(f"{nom} non vide", n > 0, f"{n} lignes")
        doublons = df.groupBy(*cle).count().where("count > 1").count()
        regle(f"{nom} : clé {'+'.join(cle)} unique", doublons == 0, f"{doublons} doublons" if doublons else "")

    # Toutes les villes du périmètre, toutes les années complètes, avec un prix
    ville_annee = tables["dvfplus/prix_m2_ville_annee"].where(F.col("prix_m2_median").isNotNull())
    for v in sorted(noms_villes):
        annees = {r.annee for r in ville_annee.where(F.col("ville") == v).select("annee").collect()}
        manquantes = sorted(set(ANNEES_DVFPLUS_COMPLETES) - annees)
        regle(f"DVF+ {v} : prix pour 2014-2025", not manquantes, f"années manquantes {manquantes}" if manquantes else "")

    # Croisement météo x prix : chaque ville du périmètre sur les 5 années communes (2021-2025)
    n_croisement = tables["croisement/ville_annee"].count()
    regle("croisement : 5 années par ville", n_croisement == 5 * len(noms_villes), f"{n_croisement} lignes")

    # Médianes dans les bornes de la méthode
    hors_bornes = tables["dvfplus/prix_m2_commune_annee"].where(
        ~F.col("prix_m2_median").between(PRIX_M2_MIN, PRIX_M2_MAX)
    ).count()
    regle("médianes DVF+ dans les bornes de la méthode", hors_bornes == 0, hors_bornes or "")

    # Contrôles croisés avec les sources de référence
    moy = lambda df, col: df.select(F.avg(F.abs(col))).first()[0]  # noqa: E731
    e_terra = moy(tables["dvf/controle_terralyse"], "ecart_pct")
    regle(f"DVF Etalab vs Terralyse < {ECART_MAX_TERRALYSE_PCT} %", e_terra is not None and e_terra < ECART_MAX_TERRALYSE_PCT,
          f"{e_terra:.2f} %" if e_terra is not None else "aucune ligne comparable")
    e_etalab = moy(tables["dvfplus/controle"], "ecart_dvf_etalab_pct")
    regle(f"DVF+ vs DVF Etalab < {ECART_MAX_DVF_ETALAB_PCT} %", e_etalab is not None and e_etalab < ECART_MAX_DVF_ETALAB_PCT,
          f"{e_etalab:.2f} %" if e_etalab is not None else "aucune ligne comparable")

    # Assurance : toujours présentée comme une estimation, vide seulement si la ville n'a pas de prime relevée
    assurance = tables["assurance/prix_assurance_ville_annee"]
    regle("prime : est_estimation = true partout", assurance.where(~F.col("est_estimation")).count() == 0)
    incoherentes = assurance.where(
        F.col("prime_estimee_eur").isNull() & (F.col("statut_prime") == "releve")
    ).count()
    regle("prime estimée présente pour les villes relevées", incoherentes == 0, incoherentes or "")
    absentes = sorted({r.ville for r in assurance.where(F.col("statut_prime") != "releve").select("ville").collect()})
    if absentes:
        print(f"[qualite] INFO   prime non relevée (à compléter dans data/ref/assurance/prix_villes.csv) : {absentes}")

    spark.stop()
    print(f"[qualite] {len(echecs)} échec(s)" + (f" : {echecs}" if echecs else ""))
    sys.exit(1 if echecs else 0)


if __name__ == "__main__":
    main()
