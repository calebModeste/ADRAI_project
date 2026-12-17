"""Contrôle qualité des résultats de la partie "où acheter en France ?". À lancer après les autres jobs.

Chaque règle affiche OK ou ÉCHEC ; le job se termine en erreur (code 1) si une règle échoue,
ce qui fait échouer scripts/run_jobs.sh.
"""

import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # src/ : modules communs
from commun import MODE, PROD, lire_resultat, lire_villes_etude, session  # noqa: E402
from prix.methode import PRIX_M2_MAX, PRIX_M2_MIN  # noqa: E402

# Seuils d'alerte des contrôles croisés (écart absolu moyen, en %)
ECART_MAX_TERRALYSE_PCT = 2.0
ECART_MAX_DVF_ETALAB_PCT = 1.0
ANNEES_DVFPLUS_COMPLETES = range(2014, 2026)
# Contrôles croisés sur les communes d'au moins VENTES_MIN_CONTROLE ventes : en dessous, une médiane
# bouge beaucoup d'une source à l'autre pour quelques ventes de différence (petites communes, mode prod).
VENTES_MIN_CONTROLE = 50
# Départements absents de DVF : Alsace-Moselle (livre foncier) et Mayotte.
# Les collectivités d'outre-mer (975, 977, 978, 984, 986-989) n'y sont pas non plus : seuls comptent
# les départements de métropole et les DROM 971 à 974.
DEPARTEMENTS_HORS_DVF = {"57", "67", "68", "976"}
DROM_DANS_DVF = {"971", "972", "973", "974"}

CLES = {
    "dvf/prix_m2_commune_annee": ["code_insee", "annee"],
    "dvf/prix_m2_ville_annee": ["code_commune_ville", "annee"],
    "dvf/controle_terralyse": ["code_insee", "annee"],
    "stats_dvf/prix_mensuel_commune": ["code_insee", "annee_mois"],
    "stats_dvf/prix_mensuel_section": ["code_section", "annee_mois"],
    "dvfplus/prix_m2_commune_annee": ["code_insee", "annee"],
    "dvfplus/prix_m2_ville_annee": ["code_commune_ville", "annee"],
    "dvfplus/prix_m2_departement_annee": ["code_departement", "annee"],
    "dvfplus/prix_m2_france_annee": ["perimetre", "annee"],
    "dvfplus/controle": ["code_insee", "annee"],
    "dvfplus/ventes": ["idmutation"],
    "referentiel/communes": ["code_insee"],
    "referentiel/departements": ["code_departement"],
    "dpe/dpe_commune": ["code_insee"],
    "dpe/dpe_commune_annee": ["code_insee", "annee"],
    "dpe/dpe_departement": ["code_departement"],
    "fiscalite/taxe_fonciere_commune": ["code_insee", "annee"],
    "fiscalite/taxe_fonciere_departement": ["code_departement", "annee"],
    "loyers/loyers_commune": ["code_insee", "annee", "type_logement"],
    "demographie/population_commune": ["code_insee"],
    "demographie/construction_commune_annee": ["code_insee", "annee"],
    "demographie/dynamique_commune": ["code_insee"],
    "risques/catnat_commune": ["code_insee"],
    "risques/catnat_commune_annee": ["code_insee", "annee", "groupe"],
    "risques/argiles_commune": ["code_insee"],
    "synthese/communes": ["code_insee"],
    "synthese/departements": ["code_departement"],
}

echecs = []


def regle(nom, ok, detail=""):
    print(f"[qualite] {'OK    ' if ok else 'ÉCHEC '} {nom}{' : ' + str(detail) if detail else ''}")
    if not ok:
        echecs.append(nom)


def main():
    spark = session("controle-qualite")
    print(f"[qualite] mode {MODE}")
    etude = lire_villes_etude(spark).select("code_commune_ville", "ville").distinct()
    noms_villes = {r.ville for r in etude.collect()}

    tables = {}
    for nom, cle in CLES.items():
        df = lire_resultat(spark, nom)
        tables[nom] = df
        n = df.count()
        regle(f"{nom} non vide", n > 0, f"{n} lignes")
        doublons = df.groupBy(*cle).count().where("count > 1").count()
        regle(f"{nom} : clé {'+'.join(cle)} unique", doublons == 0, f"{doublons} doublons" if doublons else "")

    # Villes de l'étude : toutes les années complètes, avec un prix
    ville_annee = (tables["dvfplus/prix_m2_ville_annee"].where(F.col("prix_m2_median").isNotNull())
                   .join(etude.select("code_commune_ville"), "code_commune_ville"))
    for v in sorted(noms_villes):
        annees = {r.annee for r in ville_annee.where(F.col("ville") == v).select("annee").collect()}
        manquantes = sorted(set(ANNEES_DVFPLUS_COMPLETES) - annees)
        regle(f"DVF+ {v} : prix pour 2014-2025", not manquantes, f"années manquantes {manquantes}" if manquantes else "")

    # Mode prod : chaque département couvert par DVF a un prix pour toutes les années complètes
    if PROD:
        dep = tables["dvfplus/prix_m2_departement_annee"].where(F.col("prix_m2_median").isNotNull())
        attendus = {r.code_departement for r in tables["referentiel/departements"].collect()
                    if len(r.code_departement) == 2 or r.code_departement in DROM_DANS_DVF} - DEPARTEMENTS_HORS_DVF
        annees_par_dep = {r.code_departement: set(r.annees) for r in
                          dep.groupBy("code_departement").agg(F.collect_set("annee").alias("annees")).collect()}
        incomplets = sorted(d for d in attendus if not set(ANNEES_DVFPLUS_COMPLETES) <= annees_par_dep.get(d, set()))
        regle(f"DVF+ : {len(attendus)} départements avec un prix pour 2014-2025", not incomplets,
              f"incomplets : {incomplets}" if incomplets else "")
        n_communes = tables["dvfplus/prix_m2_commune_annee"].where(F.col("annee") == 2025).where(
            F.col("prix_m2_median").isNotNull()).count()
        print(f"[qualite] INFO   communes avec un prix médian en 2025 (au moins 5 ventes) : {n_communes}")

    # Médianes dans les bornes de la méthode
    hors_bornes = tables["dvfplus/prix_m2_commune_annee"].where(
        ~F.col("prix_m2_median").between(PRIX_M2_MIN, PRIX_M2_MAX)
    ).count()
    regle("médianes DVF+ dans les bornes de la méthode", hors_bornes == 0, hors_bornes or "")

    # Contrôles croisés avec les sources de référence
    moy = lambda df, col: df.where(F.col("ventes") >= VENTES_MIN_CONTROLE).select(F.avg(F.abs(col))).first()[0]  # noqa: E731
    e_terra = moy(tables["dvf/controle_terralyse"], "ecart_pct")
    regle(f"DVF Etalab vs Terralyse < {ECART_MAX_TERRALYSE_PCT} %", e_terra is not None and e_terra < ECART_MAX_TERRALYSE_PCT,
          f"{e_terra:.2f} %" if e_terra is not None else "aucune ligne comparable")
    e_etalab = moy(tables["dvfplus/controle"], "ecart_dvf_etalab_pct")
    regle(f"DVF+ vs DVF Etalab < {ECART_MAX_DVF_ETALAB_PCT} %", e_etalab is not None and e_etalab < ECART_MAX_DVF_ETALAB_PCT,
          f"{e_etalab:.2f} %" if e_etalab is not None else "aucune ligne comparable")

    # Synthèse : chaque commune du périmètre a ses indicateurs principaux, dans des bornes plausibles
    syn = tables["synthese/communes"].join(lire_villes_etude(spark).select("code_insee"), "code_insee")
    # DPE : seulement les départements téléchargés (en prod, init peut s'arrêter avant la fin : LIMITE_MINUTES)
    deps_dpe = [r.code_departement for r in tables["dpe/dpe_departement"].select("code_departement").collect()]
    for col in ("prix_m2", "taux_tfb_pct", "part_fg_pct", "population_2022", "loyer_m2_appartement", "arretes_catnat"):
        lignes = syn.where(F.col("code_departement").isin(deps_dpe)) if col == "part_fg_pct" else syn
        vides = sorted(r.code_insee for r in lignes.where(F.col(col).isNull()).select("code_insee").collect())
        regle(f"synthèse : {col} renseigné pour les communes de l'étude", not vides, f"vides : {vides}" if vides else "")
    # Taux global de taxe foncière (commune + intercommunalité + taxes spéciales) : il dépasse 100 % dans quelques
    # communes de l'Aude (ex. Saint-Nazaire-d'Aude 101,13 % en 2025, données DGFiP) : borne à 150 %.
    bornes = {"rendement_brut_appartement_pct": (1, 15), "taux_tfb_pct": (0, 150), "part_fg_pct": (0, 100),
              "part_ventes_argile_moyen_fort_pct": (0, 100)}
    for col, (mini, maxi) in bornes.items():
        n = tables["synthese/communes"].where(~F.col(col).between(mini, maxi)).count()
        regle(f"synthèse : {col} entre {mini} et {maxi}", n == 0, n or "")

    # Taxe foncière : 5 années (2021-2025) pour les villes de l'étude ; ailleurs, les communes fusionnées ou créées
    # entre 2021 et 2025 n'ont pas toutes les années (information, pas une erreur)
    par_commune = tables["fiscalite/taxe_fonciere_commune"].groupBy("code_insee").count()
    villes = par_commune.join(etude.select(F.col("code_commune_ville").alias("code_insee")), "code_insee")
    regle("taxe foncière : 5 années pour les villes de l'étude", villes.where("count = 5").count() == len(noms_villes))
    incompletes = par_commune.where("count != 5").count()
    print(f"[qualite] INFO   taxe foncière : {incompletes} communes sans les 5 années (fusions, créations de communes)")
    # DPE : les parts A à G somment à 100 %
    dpe = tables["dpe/dpe_commune"]
    ecart = dpe.where(F.abs(sum(F.col(f"dpe_{e}") for e in "abcdefg") - F.col("dpe")) > 0).count()
    regle("DPE : étiquettes A-G = total", ecart == 0, ecart or "")

    spark.stop()
    print(f"[qualite] {len(echecs)} échec(s)" + (f" : {echecs}" if echecs else ""))
    sys.exit(1 if echecs else 0)


if __name__ == "__main__":
    main()
