"""Prix médian au m² par commune et par année, 2014 -> 2026 (1er semestre), depuis DVF+ open-data (Cerema).

DVF+ donne déjà une ligne par vente (mutation), le type de bien (codtypbien) et des coordonnées.
Il prolonge les séries de dvf_prix_communes.py (DVF Etalab, 2021-2025 seulement) jusqu'en 2014.

Entrées (HDFS) :
    /data/staging/dvfplus/region=*/*.csv         CSV extraits des archives Cerema (séparateur |)
    /data/ref/villes.csv                          périmètre
    /data/processed/prix_m2_commune_annee         résultat DVF Etalab, pour contrôle sur 2021-2025
    /data/raw/terralyse/...series...csv           agrégat Terralyse, pour contrôle

Sorties :
    prix_m2_dvfplus_commune_annee   (HDFS Parquet + CSV local)
    prix_m2_dvfplus_ville_annee     (HDFS Parquet + CSV local)
    controle_dvfplus                (HDFS Parquet + CSV local) : écarts avec DVF Etalab et Terralyse
    ventes_dvfplus                  (HDFS Parquet UNIQUEMENT) : une ligne par vente retenue, avec x/y Lambert 93,
                                    pour croiser plus tard avec des zonages de risque. Données individuelles :
                                    jamais exportées hors de HDFS ni publiées.

Méthode : actes "Vente" et VEFA portant sur exactement une maison (codtypbien 111) ou un appartement (121),
surface du logement (sbatmai / sbatapt) 20-500 m², prix 1 000-50 000 €/m², une seule commune.
Mêmes filtres et même agrégation que dvf_prix_communes.py.
"""

import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from dvf_prix_communes import agreger, ecrire  # noqa: E402  (même méthode d'agrégation)

HDFS = os.environ.get("HDFS_URL", "hdfs://namenode:9000")
UNE_MAISON, UN_APPARTEMENT = "111", "121"


def ventes_dvfplus(spark, codes):
    brut = spark.read.option("header", True).option("sep", "|").csv(
        f"{HDFS}/data/staging/dvfplus/region=*/*.csv"
    )
    maison = F.col("codtypbien") == UNE_MAISON
    surface = F.when(maison, F.col("sbatmai")).otherwise(F.col("sbatapt")).cast("double")
    return (
        brut.where(
            F.col("libnatmut").isin("Vente", "Vente en l'état futur d'achèvement")
            & F.col("codtypbien").isin(UNE_MAISON, UN_APPARTEMENT)
        )
        # l_codinsee contient une liste quand la vente touche plusieurs communes : la jointure exacte les exclut
        .join(F.broadcast(codes), F.col("l_codinsee") == F.col("code_insee"))
        .select(
            "idmutation", "code_insee",
            F.col("anneemut").cast("int").alias("annee"),
            F.col("moismut").cast("int").alias("mois"),
            F.when(maison, "Maison").otherwise("Appartement").alias("type_logement"),
            (F.col("vefa") == "True").alias("neuf"),
            F.col("valeurfonc").cast("double").alias("valeur_fonciere"),
            surface.alias("surface"),
            F.col("geompar_x").cast("double").alias("x_l93"),
            F.col("geompar_y").cast("double").alias("y_l93"),
        )
        .withColumn("prix_m2", F.col("valeur_fonciere") / F.col("surface"))
        .where(F.col("surface").between(20, 500) & F.col("prix_m2").between(1000, 50000))
    )


def main():
    spark = SparkSession.builder.appName("adrai-prix-dvfplus").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    villes = spark.read.option("header", True).csv(f"{HDFS}/data/ref/villes.csv")
    ventes = ventes_dvfplus(spark, villes.select("code_insee")).cache()

    ventes.join(villes, "code_insee").write.mode("overwrite").parquet(f"{HDFS}/data/processed/ventes_dvfplus")
    print(f"[dvfplus] écrit : ventes_dvfplus ({ventes.count()} ventes, HDFS seulement)")

    par_commune = agreger(ventes, "code_insee").join(villes, "code_insee", "left").orderBy("code_insee", "annee")
    ecrire(par_commune, "prix_m2_dvfplus_commune_annee")

    par_ville = (
        agreger(ventes.join(F.broadcast(villes), "code_insee"), "code_commune_ville")
        .join(villes.select("code_commune_ville", "ville", "code_departement").distinct(), "code_commune_ville")
        .orderBy("ville", "annee")
    )
    ecrire(par_ville, "prix_m2_dvfplus_ville_annee")

    # Contrôle : même commune, même année, avec DVF Etalab (2021-2025) et Terralyse (2014-2025)
    etalab = spark.read.parquet(f"{HDFS}/data/processed/prix_m2_commune_annee").select(
        "code_insee", "annee", F.col("prix_m2_median").alias("prix_m2_dvf_etalab")
    )
    terralyse = spark.read.option("header", True).csv(
        f"{HDFS}/data/raw/terralyse/prix-immobilier-communes-series-2014-2025.csv"
    ).select("code_insee", F.col("annee").cast("int").alias("annee"),
             F.col("prix_m2_median").cast("int").alias("prix_m2_terralyse"))
    ecart = lambda ref: F.round(100 * (F.col("prix_m2_median") / F.col(ref) - 1), 1)
    controle = (
        par_commune.select("code_insee", "annee", "prix_m2_median", "ventes")
        .join(etalab, ["code_insee", "annee"], "left")
        .join(terralyse, ["code_insee", "annee"], "left")
        .withColumn("ecart_dvf_etalab_pct", ecart("prix_m2_dvf_etalab"))
        .withColumn("ecart_terralyse_pct", ecart("prix_m2_terralyse"))
        .orderBy("code_insee", "annee")
    )
    ecrire(controle, "controle_dvfplus")
    controle.select(
        F.count("ecart_dvf_etalab_pct").alias("n_vs_etalab"),
        F.round(F.avg(F.abs("ecart_dvf_etalab_pct")), 2).alias("ecart_moy_etalab_pct"),
        F.count("ecart_terralyse_pct").alias("n_vs_terralyse"),
        F.round(F.avg(F.abs("ecart_terralyse_pct")), 2).alias("ecart_moy_terralyse_pct"),
    ).show()
    par_ville.select("ville", "annee", "prix_m2_median", "ventes").orderBy("ville", "annee").show(60)
    spark.stop()


if __name__ == "__main__":
    main()
