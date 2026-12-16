"""Prix médian au m² par commune et par année (2021-2025), calculé avec Spark depuis les DVF brutes d'Etalab.

Entrées (HDFS) :
    /data/raw/dvf/<année>/full.csv.gz     DVF géolocalisées (une ligne par local ou parcelle)
    /data/ref/villes.csv                  périmètre (codes INSEE, arrondissements de Paris compris)
    /data/raw/terralyse/...series...csv   agrégat Terralyse, pour contrôler nos chiffres

Sorties (HDFS /data/processed/dvf/ en Parquet + copie CSV dans data/processed/dvf/) :
    prix_m2_commune_annee   clé code_insee × annee (arrondissements pour Paris)
    prix_m2_ville_annee     clé code_commune_ville × annee (Paris = 75056), pour joindre avec la météo
    controle_terralyse      écart entre notre médiane et celle de Terralyse

Méthode : voir src/prix/methode.py. Ici, DVF brut donne une ligne par local : on regroupe par acte
(id_mutation) et on ne garde que les actes avec un seul logement, aucun autre local hors dépendances
et une seule valeur foncière.

Option : --france pour calculer toutes les communes (pas seulement le périmètre).
"""

import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # src/ : modules communs
from commun import RAW, ecrire, lire_csv, lire_villes, session  # noqa: E402
from prix.methode import (  # noqa: E402
    APPARTEMENT, MAISON, VEFA, VENTE, agreger, agreger_par_ville, ecart_pct, filtre_valeurs_aberrantes,
)

LOGEMENTS = [MAISON, APPARTEMENT]


def lire_dvf(spark):
    return (
        lire_csv(spark, f"{RAW}/dvf/*/full.csv.gz")
        .select(
            "id_mutation", "date_mutation", "nature_mutation", "code_commune",
            "type_local", "id_parcelle",
            F.col("valeur_fonciere").cast("double").alias("valeur_fonciere"),
            F.col("surface_reelle_bati").cast("double").alias("surface_reelle_bati"),
            F.col("nombre_pieces_principales").cast("int").alias("nb_pieces"),
        )
        .where(F.col("nature_mutation").isin(VENTE, VEFA))
    )


def ventes_logement(dvf):
    """Une ligne par acte retenu, avec son prix au m²."""
    # Un même local peut apparaître sur plusieurs lignes (une par nature de culture) : dédoublonnage.
    locaux = dvf.where(F.col("type_local").isNotNull()).dropDuplicates(
        ["id_mutation", "id_parcelle", "type_local", "surface_reelle_bati", "nb_pieces"]
    )
    est_logement = F.col("type_local").isin(LOGEMENTS)

    actes = locaux.groupBy("id_mutation").agg(
        F.first("date_mutation").alias("date_mutation"),
        F.first("nature_mutation").alias("nature_mutation"),
        F.first("code_commune").alias("code_insee"),
        F.countDistinct("valeur_fonciere").alias("nb_valeurs"),
        F.first("valeur_fonciere").alias("valeur_fonciere"),
        F.sum(F.when(est_logement, 1).otherwise(0)).alias("nb_logements"),
        F.sum(F.when(~est_logement & (F.col("type_local") != "Dépendance"), 1).otherwise(0)).alias("nb_autres"),
        F.max(F.when(est_logement, F.col("type_local"))).alias("type_logement"),
        F.max(F.when(est_logement, F.col("surface_reelle_bati"))).alias("surface"),
    )

    return (
        actes.where((F.col("nb_logements") == 1) & (F.col("nb_autres") == 0) & (F.col("nb_valeurs") == 1))
        .withColumn("prix_m2", F.col("valeur_fonciere") / F.col("surface"))
        .transform(filtre_valeurs_aberrantes)
        .withColumn("annee", F.year(F.to_date("date_mutation")))
        .withColumn("neuf", F.col("nature_mutation") == VEFA)
        .select("code_insee", "annee", "type_logement", "neuf", "prix_m2")
    )


def main():
    france = "--france" in sys.argv
    spark = session("prix-dvf")

    villes = lire_villes(spark)
    dvf = lire_dvf(spark)
    if not france:
        # Filtre précoce : on ne garde que les lignes du périmètre avant les agrégations.
        dvf = dvf.join(F.broadcast(villes.select(F.col("code_insee").alias("code_commune"))), "code_commune")

    ventes = ventes_logement(dvf).cache()

    par_commune = agreger(ventes, "code_insee")
    if not france:
        par_commune = par_commune.join(villes, "code_insee", "left")
    par_commune = par_commune.orderBy("code_insee", "annee")
    ecrire(par_commune, "dvf/prix_m2_commune_annee")
    ecrire(agreger_par_ville(ventes, villes), "dvf/prix_m2_ville_annee")

    terralyse = lire_csv(spark, f"{RAW}/terralyse/prix-immobilier-communes-series-2014-2025.csv").select(
        "code_insee",
        F.col("annee").cast("int").alias("annee"),
        F.col("prix_m2_median").cast("int").alias("prix_m2_terralyse"),
        F.col("ventes").cast("int").alias("ventes_terralyse"),
    )
    controle = (
        par_commune.select("code_insee", "annee", "prix_m2_median", "ventes")
        .join(terralyse, ["code_insee", "annee"], "inner")
        .withColumn("ecart_pct", ecart_pct("prix_m2_median", "prix_m2_terralyse"))
        .orderBy("code_insee", "annee")
    )
    ecrire(controle, "dvf/controle_terralyse")
    controle.select(
        F.count("*").alias("lignes"),
        F.round(F.avg(F.abs("ecart_pct")), 2).alias("ecart_abs_moyen_pct"),
        F.max(F.abs("ecart_pct")).alias("ecart_abs_max_pct"),
    ).show()

    spark.stop()


if __name__ == "__main__":
    main()
