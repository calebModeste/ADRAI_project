"""Prime d'assurance habitation ESTIMÉE par ville et par année, croisée avec les prix au m².

Il n'existe pas de série ouverte de prime par ville : la prime ci-dessous est une ESTIMATION,
jamais une donnée observée (colonne est_estimation = true dans toutes les lignes).

    prime_estimee(ville, a) = prime_moyenne_ville(a_ref) × indice_national(a) / indice_national(a_ref)
    coef_prime_ville        = prime_moyenne_ville(a_ref) / moyenne_nationale(a_ref)

Entrées (HDFS) :
    /data/ref/assurance_indice_national.csv   indice base 100 (2019), Le Comparateur Assurance
    /data/ref/assurance_prix_villes.csv       prime moyenne par ville (instantané), même source
    /data/processed/prix_m2_dvfplus_ville_annee   produit par src/prix/dvfplus_prix_communes.py (2014-2026)

Sortie (HDFS Parquet + CSV local) :
    prix_assurance_ville_annee   clé code_commune_ville × annee
"""

import os

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

HDFS = os.environ.get("HDFS_URL", "hdfs://namenode:9000")
LOCAL_OUT = "file:///opt/project/data/processed"
ANNEE_BASE_EVOLUTION = 2019  # année de base de l'indice des primes (base 100)
PREMIERE_ANNEE = 2019       # avant 2019, pas d'indice de prime : on ne garde pas ces années
ANNEE_PARTIELLE = 2026      # DVF+ ne couvre que le 1er semestre 2026


def main():
    spark = SparkSession.builder.appName("adrai-prime-estimee").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    lire = lambda chemin: spark.read.option("header", True).csv(f"{HDFS}{chemin}")

    indice = lire("/data/ref/assurance_indice_national.csv").select(
        F.col("annee").cast("int").alias("annee"),
        F.col("indice_prime_national").cast("double").alias("indice_prime_national"),
    )
    villes = lire("/data/ref/assurance_prix_villes.csv").select(
        "code_commune_ville",
        F.col("prime_moyenne_ville_eur").cast("double").alias("prime_ref_eur"),
        F.col("moyenne_nationale_eur").cast("double").alias("moyenne_nationale_eur"),
        F.col("annee_reference").cast("int").alias("annee_ref"),
        F.col("statut").alias("statut_prime"),
    )
    indice_ref = indice.select(
        F.col("annee").alias("annee_ref"), F.col("indice_prime_national").alias("indice_ref")
    )
    prix = spark.read.parquet(f"{HDFS}/data/processed/prix_m2_dvfplus_ville_annee").where(
        F.col("annee") >= PREMIERE_ANNEE
    )

    w = Window.partitionBy("code_commune_ville")
    base = lambda col: F.first(
        F.when(F.col("annee") == ANNEE_BASE_EVOLUTION, F.col(col)), ignorenulls=True
    ).over(w)

    table = (
        prix.join(indice, "annee", "left")
        .join(villes, "code_commune_ville", "left")
        .join(F.broadcast(indice_ref), "annee_ref", "left")
        .withColumn("coef_prime_ville", F.round(F.col("prime_ref_eur") / F.col("moyenne_nationale_eur"), 3))
        .withColumn(
            "prime_estimee_eur",
            F.round(F.col("prime_ref_eur") * F.col("indice_prime_national") / F.col("indice_ref"), 2),
        )
        .withColumn("est_estimation", F.lit(True))
        .withColumn("annee_partielle", F.col("annee") == ANNEE_PARTIELLE)
        # Évolutions depuis 2021 (en %), pour comparer la dynamique prix / prime
        .withColumn(
            f"evol_prix_m2_depuis_{ANNEE_BASE_EVOLUTION}_pct",
            F.round(100 * (F.col("prix_m2_median") / base("prix_m2_median") - 1), 1),
        )
        .withColumn(
            f"evol_prime_depuis_{ANNEE_BASE_EVOLUTION}_pct",
            F.round(100 * (F.col("indice_prime_national") / base("indice_prime_national") - 1), 1),
        )
        .select(
            "code_commune_ville", "ville", "code_departement", "annee",
            "prix_m2_median", "prix_m2_median_appartement", "prix_m2_median_maison", "ventes",
            "indice_prime_national", "coef_prime_ville", "prime_estimee_eur", "statut_prime", "est_estimation", "annee_partielle",
            f"evol_prix_m2_depuis_{ANNEE_BASE_EVOLUTION}_pct", f"evol_prime_depuis_{ANNEE_BASE_EVOLUTION}_pct",
        )
        .orderBy("ville", "annee")
    )

    table.write.mode("overwrite").parquet(f"{HDFS}/data/processed/prix_assurance_ville_annee")
    table.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{LOCAL_OUT}/prix_assurance_ville_annee")
    table.show(60, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
