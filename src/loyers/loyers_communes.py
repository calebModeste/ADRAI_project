"""Loyers d'annonce par commune (Carte des loyers, ANIL / ministère du Logement), 2022 à 2025.

Avec le prix au m² de DVF+, ils donnent le rendement locatif brut : loyer annuel / prix d'achat.

Entrées (HDFS) :
    /data/raw/loyers/<année>/loyers_<appartement|maison>.csv   (scripts/init.sh) ; ISO-8859-1, séparateur ;,
                                                               virgule décimale
Sortie (HDFS /data/processed/loyers/ en Parquet + CSV dans data/processed/loyers/) :
    loyers_commune   une ligne par commune, année et type de bien : loyer prédit €/m² charges comprises,
                     intervalle de prédiction, niveau de calcul (commune ou maille de communes voisines),
                     nombre d'annonces dans la commune

Limites (note méthodologique de l'ANIL) : loyers d'annonce et non loyers signés ; pour les petites communes
le loyer est celui d'une maille de communes voisines (colonne niveau = "maille") ; le découpage des mailles a
changé en 2025, les valeurs 2024 et 2025 d'une même maille ne sont pas directement comparables.
"""

import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # src/ : modules communs
from commun import RAW, ecrire, nombre, session  # noqa: E402


def main():
    spark = session("loyers")
    brut = (
        spark.read.option("header", True).option("sep", ";").option("encoding", "ISO-8859-1")
        .csv(f"{RAW}/loyers/*/*.csv")
        .withColumn("fichier", F.input_file_name())
    )
    loyers = brut.select(
        F.col("INSEE_C").alias("code_insee"),
        F.col("LIBGEO").alias("nom"),
        F.col("DEP").alias("code_departement"),
        F.regexp_extract("fichier", r"/loyers/(\d{4})/", 1).cast("int").alias("annee"),
        F.when(F.col("fichier").contains("maison"), "Maison").otherwise("Appartement").alias("type_logement"),
        F.round(nombre("loypredm2"), 2).alias("loyer_m2"),
        F.round(nombre("`lwr.IPm2`"), 2).alias("loyer_m2_bas"),
        F.round(nombre("`upr.IPm2`"), 2).alias("loyer_m2_haut"),
        F.lower("TYPPRED").alias("niveau"),
        F.col("nbobs_com").cast("int").alias("annonces_commune"),
    ).where(F.col("loyer_m2").isNotNull())
    ecrire(loyers.orderBy("code_insee", "annee", "type_logement"), "loyers/loyers_commune")
    loyers.where(F.col("code_insee").isin("75115", "31555", "35238", "34172")).orderBy("code_insee", "annee").show(40)
    spark.stop()


if __name__ == "__main__":
    main()
