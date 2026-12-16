"""Séries MENSUELLES de prix au m² pour le périmètre, depuis les Statistiques DVF d'Etalab.

Source : https://www.data.gouv.fr/datasets/statistiques-dvf (fichier stats_dvf.csv, ~3,6 M lignes),
calculé par Etalab sur les mêmes DVF que src/dvf/dvf_prix_communes.py, de juillet 2021 à juin 2026.

Intérêt par rapport au calcul annuel :
    - le pas mensuel permet de regarder les prix et les ventes avant / après un épisode météo daté ;
    - la section cadastrale (sous-quartier) permettra de croiser avec des zonages de risque fins (argiles, inondation).

Différences de méthode avec dvf_prix_communes.py (à ne pas mélanger dans un même graphique sans le dire) :
    Etalab garde aussi la VEFA (neuf) et les adjudications, et ne filtre pas les surfaces / prix extrêmes.

Entrées (HDFS) : /data/raw/stats_dvf/stats_dvf.csv, /data/ref/villes.csv
Sorties (HDFS /data/processed/stats_dvf/ en Parquet + CSV dans data/processed/stats_dvf/) :
    prix_mensuel_commune   ville entière (75056…) et arrondissements × mois
    prix_mensuel_section   sections cadastrales des communes du périmètre × mois
"""

import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # src/ : modules communs
from commun import RAW, ecrire, lire_csv, lire_villes, session  # noqa: E402

MESURES = [
    "nb_ventes_apt_maison", "med_prix_m2_apt_maison", "moy_prix_m2_apt_maison",
    "nb_ventes_appartement", "med_prix_m2_appartement",
    "nb_ventes_maison", "med_prix_m2_maison",
]


def main():
    spark = session("stats-dvf-mensuel")

    villes = lire_villes(spark)
    # Codes du périmètre : arrondissements/communes ET villes entières (75056 pour Paris)
    codes = (
        villes.select(F.col("code_insee").alias("code"), "ville", "code_commune_ville")
        .union(villes.select(F.col("code_commune_ville").alias("code"), "ville", "code_commune_ville"))
        .distinct()
    )

    stats = (
        lire_csv(spark, f"{RAW}/stats_dvf/stats_dvf.csv")
        .select(
            "code_geo", "libelle_geo", "code_parent", "echelle_geo", "annee_mois",
            *[F.col(c).cast("int").alias(c) for c in MESURES],
        )
        .withColumn("annee", F.substring("annee_mois", 1, 4).cast("int"))
        .withColumn("mois", F.substring("annee_mois", 6, 2).cast("int"))
    )
    colonnes = ["annee_mois", "annee", "mois", *MESURES]

    communes = (
        stats.where(F.col("echelle_geo") == "commune")
        .join(F.broadcast(codes), F.col("code_geo") == F.col("code"))
        .withColumn(
            "niveau",
            F.when(F.col("code_geo") == F.col("code_commune_ville"), "ville").otherwise("arrondissement"),
        )
        .select(
            F.col("code_geo").alias("code_insee"), F.col("libelle_geo").alias("nom"),
            "ville", "code_commune_ville", "niveau", *colonnes,
        )
        .orderBy("ville", "niveau", "code_insee", "annee_mois")
    )
    ecrire(communes, "stats_dvf/prix_mensuel_commune")

    sections = (
        stats.where(F.col("echelle_geo") == "section")
        .join(F.broadcast(codes), F.col("code_parent") == F.col("code"))
        .select(
            F.col("code_geo").alias("code_section"), F.col("code_parent").alias("code_insee"),
            "ville", *colonnes,
        )
        .orderBy("ville", "code_section", "annee_mois")
    )
    ecrire(sections, "stats_dvf/prix_mensuel_section")

    # Aperçu : ventes et médiane par ville entière et par an (moyenne des médianes mensuelles, pour lecture)
    (
        communes.where(F.col("niveau") == "ville")
        .groupBy("ville", "annee")
        .agg(
            F.sum("nb_ventes_apt_maison").alias("ventes"),
            F.count("*").alias("nb_mois"),
            F.round(F.avg("med_prix_m2_apt_maison")).cast("int").alias("moyenne_des_medianes_mensuelles"),
        )
        .orderBy("ville", "annee")
        .show(40, truncate=False)
    )
    spark.stop()


if __name__ == "__main__":
    main()
