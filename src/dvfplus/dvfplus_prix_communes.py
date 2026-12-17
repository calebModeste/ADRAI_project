"""Prix médian au m² par commune et par année, 2014 -> 2026 (1er semestre), depuis DVF+ open-data (Cerema).

DVF+ donne déjà une ligne par vente (mutation), le type de bien (codtypbien) et des coordonnées.
Il prolonge les séries de dvf_prix_communes.py (DVF Etalab, 2021-2025 seulement) jusqu'en 2014.

Entrées (HDFS) :
    /data/staging/dvfplus/region=*/*.csv         CSV extraits des archives Cerema (séparateur |) ;
                                                  mode test : seulement les régions des 4 villes
    périmètre du mode (commun.lire_villes)        test : data/ref/villes.csv ; prod : toutes les communes
    /data/processed/dvf/prix_m2_commune_annee     résultat DVF Etalab, pour contrôle sur 2021-2025
    /data/raw/terralyse/...series...csv           agrégat Terralyse, pour contrôle

Sorties (HDFS /data/processed/dvfplus/ en Parquet + CSV dans data/processed/dvfplus/) :
    prix_m2_commune_annee
    prix_m2_ville_annee
    prix_m2_departement_annee   pour la carte de France (en test : communes du périmètre seulement)
    prix_m2_france_annee        référence nationale des fiches communes (en test : périmètre seulement)
    controle    écarts avec DVF Etalab et Terralyse
    ventes      (HDFS Parquet UNIQUEMENT) : une ligne par vente retenue, avec x/y Lambert 93,
                                    pour croiser plus tard avec des zonages de risque. Données individuelles :
                                    jamais exportées hors de HDFS ni publiées.

Méthode : actes "Vente" et VEFA portant sur exactement une maison (codtypbien 111) ou un appartement (121),
surface du logement (sbatmai / sbatapt) 20-500 m², prix 1 000-50 000 €/m², une seule commune.
Mêmes filtres et même agrégation que dvf_prix_communes.py.
"""

import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # src/ : modules communs
from commun import (  # noqa: E402
    PROD, RAW, REGIONS_DVFPLUS, STAGING, ecrire, lire_csv, lire_resultat, lire_villes, session,
)
from prix.methode import (  # noqa: E402
    APPARTEMENT, MAISON, VEFA, VENTE, agreger, agreger_par_ville, ecart_pct, filtre_valeurs_aberrantes,
)

UNE_MAISON, UN_APPARTEMENT = "111", "121"  # codtypbien DVF+


def ventes_dvfplus(spark, codes):
    brut = lire_csv(spark, f"{STAGING}/dvfplus/region={REGIONS_DVFPLUS}/*.csv", sep="|")
    maison = F.col("codtypbien") == UNE_MAISON
    surface = F.when(maison, F.col("sbatmai")).otherwise(F.col("sbatapt")).cast("double")
    return (
        brut.where(F.col("libnatmut").isin(VENTE, VEFA) & F.col("codtypbien").isin(UNE_MAISON, UN_APPARTEMENT))
        # l_codinsee contient une liste quand la vente touche plusieurs communes : la jointure exacte les exclut
        .join(F.broadcast(codes), F.col("l_codinsee") == F.col("code_insee"))
        .select(
            "idmutation", "code_insee",
            F.col("anneemut").cast("int").alias("annee"),
            F.col("moismut").cast("int").alias("mois"),
            F.when(maison, MAISON).otherwise(APPARTEMENT).alias("type_logement"),
            (F.col("vefa") == "True").alias("neuf"),
            F.col("valeurfonc").cast("double").alias("valeur_fonciere"),
            surface.alias("surface"),
            F.col("geompar_x").cast("double").alias("x_l93"),
            F.col("geompar_y").cast("double").alias("y_l93"),
        )
        .withColumn("prix_m2", F.col("valeur_fonciere") / F.col("surface"))
        .transform(filtre_valeurs_aberrantes)
    )


def main():
    spark = session("prix-dvfplus")

    villes = lire_villes(spark)
    ventes = ventes_dvfplus(spark, villes.select("code_insee")).cache()

    # Données individuelles : HDFS seulement, jamais de CSV local
    ecrire(ventes.join(villes, "code_insee"), "dvfplus/ventes", csv_local=False)

    par_commune = agreger(ventes, "code_insee").join(villes, "code_insee", "left").orderBy("code_insee", "annee")
    ecrire(par_commune, "dvfplus/prix_m2_commune_annee")
    par_ville = agreger_par_ville(ventes, villes)
    ecrire(par_ville, "dvfplus/prix_m2_ville_annee")
    departements = lire_resultat(spark, "referentiel/departements")
    par_departement = (
        agreger(ventes.join(F.broadcast(villes.select("code_insee", "code_departement")), "code_insee"), "code_departement")
        .join(departements, "code_departement", "left")
        .withColumn("couverture", F.lit("departement entier" if PROD else "communes du perimetre test"))
        .orderBy("code_departement", "annee")
    )
    ecrire(par_departement, "dvfplus/prix_m2_departement_annee")
    par_pays = (
        agreger(ventes.withColumn("perimetre", F.lit("France" if PROD else "perimetre test")), "perimetre")
        .orderBy("annee")
    )
    ecrire(par_pays, "dvfplus/prix_m2_france_annee")

    # Contrôle : même commune, même année, avec DVF Etalab (2021-2025) et Terralyse (2014-2025)
    etalab = lire_resultat(spark, "dvf/prix_m2_commune_annee").select(
        "code_insee", "annee", F.col("prix_m2_median").alias("prix_m2_dvf_etalab")
    )
    terralyse = lire_csv(spark, f"{RAW}/terralyse/prix-immobilier-communes-series-2014-2025.csv").select(
        "code_insee", F.col("annee").cast("int").alias("annee"),
        F.col("prix_m2_median").cast("int").alias("prix_m2_terralyse"),
    )
    controle = (
        par_commune.select("code_insee", "annee", "prix_m2_median", "ventes")
        .join(etalab, ["code_insee", "annee"], "left")
        .join(terralyse, ["code_insee", "annee"], "left")
        .withColumn("ecart_dvf_etalab_pct", ecart_pct("prix_m2_median", "prix_m2_dvf_etalab"))
        .withColumn("ecart_terralyse_pct", ecart_pct("prix_m2_median", "prix_m2_terralyse"))
        .orderBy("code_insee", "annee")
    )
    ecrire(controle, "dvfplus/controle")
    controle.select(
        F.count("ecart_dvf_etalab_pct").alias("n_vs_etalab"),
        F.round(F.avg(F.abs("ecart_dvf_etalab_pct")), 2).alias("ecart_moy_etalab_pct"),
        F.count("ecart_terralyse_pct").alias("n_vs_terralyse"),
        F.round(F.avg(F.abs("ecart_terralyse_pct")), 2).alias("ecart_moy_terralyse_pct"),
    ).show()
    if not PROD:
        par_ville.select("ville", "annee", "prix_m2_median", "ventes").show(60)
    spark.stop()


if __name__ == "__main__":
    main()
