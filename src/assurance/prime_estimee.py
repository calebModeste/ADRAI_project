"""Prime d'assurance habitation ESTIMÉE par ville et par année, croisée avec les prix au m².

Il n'existe pas de série ouverte de prime par ville : la prime ci-dessous est une ESTIMATION,
jamais une donnée observée (colonne est_estimation = true dans toutes les lignes).

    prime_estimee(ville, a) = prime_moyenne_ville(a_ref) × indice_national(a) / indice_national(a_ref)
    coef_prime_ville        = prime_moyenne_ville(a_ref) / moyenne_nationale(a_ref)

Entrées (HDFS) :
    /data/ref/assurance/indice_national.csv   indice base 100 (2019), Le Comparateur Assurance
    /data/ref/assurance/prix_villes.csv       prime moyenne par ville (instantané), même source
    /data/processed/dvfplus/prix_m2_ville_annee   produit par src/dvfplus/dvfplus_prix_communes.py (2014-2026)

Sortie (HDFS /data/processed/assurance/ en Parquet + CSV dans data/processed/assurance/) :
    prix_assurance_ville_annee   clé code_commune_ville × annee
"""

import sys
from pathlib import Path

from pyspark.sql import Window
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # src/ : modules communs
from commun import REF, ecrire, lire_csv, lire_resultat, session  # noqa: E402

ANNEE_BASE_EVOLUTION = 2019  # année de base de l'indice des primes (base 100)
PREMIERE_ANNEE = 2019       # avant 2019, pas d'indice de prime : on ne garde pas ces années
ANNEE_PARTIELLE = 2026      # DVF+ ne couvre que le 1er semestre 2026


def main():
    spark = session("prime-estimee")

    indice = lire_csv(spark, f"{REF}/assurance/indice_national.csv").select(
        F.col("annee").cast("int").alias("annee"),
        F.col("indice_prime_national").cast("double").alias("indice_prime_national"),
    )
    villes = lire_csv(spark, f"{REF}/assurance/prix_villes.csv").select(
        "code_commune_ville",
        F.col("prime_moyenne_ville_eur").cast("double").alias("prime_ref_eur"),
        F.col("moyenne_nationale_eur").cast("double").alias("moyenne_nationale_eur"),
        F.col("annee_reference").cast("int").alias("annee_ref"),
        F.col("statut").alias("statut_prime"),
    )
    indice_ref = indice.select(
        F.col("annee").alias("annee_ref"), F.col("indice_prime_national").alias("indice_ref")
    )
    prix = lire_resultat(spark, "dvfplus/prix_m2_ville_annee").where(
        F.col("annee") >= PREMIERE_ANNEE
    )

    w = Window.partitionBy("code_commune_ville")
    base = lambda col: F.first(  # noqa: E731  valeur de l'année de base, par ville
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
        # Évolutions depuis l'année de base (en %), pour comparer la dynamique prix / prime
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

    ecrire(table, "assurance/prix_assurance_ville_annee")
    table.show(60, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
