"""Taux de taxe foncière par commune, 2021-2025 : le coût annuel de détention d'un logement.

Entrées (HDFS) :
    /data/raw/fiscalite/fiscalite_locale_particuliers.csv   DGFiP, taux votés (scripts/init.sh)

Sortie (HDFS /data/processed/fiscalite/ en Parquet + CSV dans data/processed/fiscalite/) :
    taxe_fonciere_commune   une ligne par commune et par année : taux global de taxe foncière sur le bâti
                            (commune + intercommunalité + taxes spéciales), taux de la taxe d'enlèvement
                            des ordures ménagères, et évolution depuis 2021 en points
    taxe_fonciere_departement   taux médian des communes du département, par année

Lecture : la taxe payée = valeur locative cadastrale du logement x taux. Le taux seul permet de comparer
les communes et de suivre les hausses votées ; il ne donne pas le montant d'un logement précis.
Paris, Lyon et Marseille ont un taux unique pour toute la ville (code 75056, 69123, 13055).
"""

import sys
from pathlib import Path

from pyspark.sql import Window
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # src/ : modules communs
from commun import RAW, ecrire, lire_csv, nombre, session  # noqa: E402


def main():
    spark = session("taxe-fonciere")
    brut = lire_csv(spark, f"{RAW}/fiscalite/fiscalite_locale_particuliers.csv", sep=";")
    taux = brut.select(
        F.col("insee_com").alias("code_insee"),
        F.col("libcom").alias("nom_dgfip"),
        F.col("dep").alias("code_departement"),
        F.col("exercice").cast("int").alias("annee"),
        nombre("taux_global_tfb").alias("taux_tfb_pct"),
        nombre("taux_plein_teom").alias("taux_teom_pct"),
    ).where(F.col("taux_tfb_pct").isNotNull()).dropDuplicates(["code_insee", "annee"])

    premiere = Window.partitionBy("code_insee").orderBy("annee")
    taux = (
        taux.withColumn("taux_tfb_2021", F.first("taux_tfb_pct").over(premiere.rowsBetween(Window.unboundedPreceding, 0)))
        .withColumn("annee_ref", F.first("annee").over(premiere.rowsBetween(Window.unboundedPreceding, 0)))
        .withColumn("evol_tfb_pts", F.when(F.col("annee_ref") == 2021, F.round(F.col("taux_tfb_pct") - F.col("taux_tfb_2021"), 2)))
        .drop("taux_tfb_2021", "annee_ref")
    )
    ecrire(taux.orderBy("code_insee", "annee"), "fiscalite/taxe_fonciere_commune")

    dep = taux.groupBy("code_departement", "annee").agg(
        F.round(F.median("taux_tfb_pct"), 2).alias("taux_tfb_median_pct"),
        F.round(F.median("taux_teom_pct"), 2).alias("taux_teom_median_pct"),
        F.count("*").alias("communes"),
    )
    ecrire(dep.orderBy("code_departement", "annee"), "fiscalite/taxe_fonciere_departement")
    taux.where(F.col("code_insee").isin("75056", "31555", "35238", "34172")).orderBy("code_insee", "annee").show(25)
    spark.stop()


if __name__ == "__main__":
    main()
