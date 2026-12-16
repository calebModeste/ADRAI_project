"""Configuration et fonctions partagées par les jobs Spark de la partie prix + assurance.

Toutes les valeurs réglables passent par des variables d'environnement, avec des valeurs par défaut
qui correspondent à docker-compose.yml + docker-compose.override.yml.

Convention des chemins HDFS (sous /data, la partie météo utilise /noaa) :
    /data/raw/<dataset>/        fichiers tels que téléchargés (CSV, .csv.gz, .zip)
    /data/staging/<dataset>/    fichiers extraits des archives, pour que Spark puisse les lire
    /data/ref/                  tables de référence saisies à la main (data/ref/ du dépôt)
    /data/processed/<dataset>/  résultats (Parquet), copiés en CSV dans data/processed/<dataset>/

<dataset> : dvf (DVF Etalab), dvfplus (DVF+ Cerema), stats_dvf (Statistiques DVF Etalab),
terralyse (contrôle), assurance. Les noms de résultats passés à ecrire() / lire_resultat()
s'écrivent donc "<dataset>/<table>".
"""

import os

from pyspark.sql import SparkSession

HDFS = os.environ.get("HDFS_URL", "hdfs://namenode:9000")
LOCAL_OUT = os.environ.get("ADRAI_LOCAL_OUT", "file:///opt/project/data/processed")

RAW = f"{HDFS}/data/raw"
STAGING = f"{HDFS}/data/staging"
REF = f"{HDFS}/data/ref"
PROCESSED = f"{HDFS}/data/processed"


def session(nom):
    """SparkSession nommée adrai-<nom> ; le master est donné par spark-submit (--master)."""
    spark = SparkSession.builder.appName(f"adrai-{nom}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def lire_csv(spark, chemin, sep=","):
    """CSV avec en-tête, tout en texte : les codes INSEE gardent leurs zéros de tête."""
    return spark.read.option("header", True).option("sep", sep).csv(chemin)


def lire_villes(spark):
    """Périmètre de l'étude : code_insee, nom, ville, code_commune_ville, code_departement."""
    return lire_csv(spark, f"{REF}/villes.csv")


def lire_resultat(spark, nom):
    return spark.read.parquet(f"{PROCESSED}/{nom}")


def ecrire(df, nom, csv_local=True):
    """Écrit un résultat en Parquet dans HDFS et, sauf données individuelles, en CSV local."""
    df.write.mode("overwrite").parquet(f"{PROCESSED}/{nom}")
    if csv_local:
        df.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{LOCAL_OUT}/{nom}")
    print(f"[adrai] écrit : {nom} ({df.count()} lignes{'' if csv_local else ', HDFS seulement'})")
