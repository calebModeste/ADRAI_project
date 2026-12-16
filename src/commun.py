"""Configuration et fonctions partagées par les jobs Spark de la partie prix + assurance.

Toutes les valeurs réglables passent par des variables d'environnement, avec des valeurs par défaut
qui correspondent à docker-compose.yml + docker-compose.override.yml.

Convention des chemins HDFS (sous /data, la partie météo utilise /noaa) :
    /data/raw/<dataset>/        fichiers tels que téléchargés (CSV, .csv.gz, .zip)
    /data/staging/<dataset>/    fichiers extraits des archives, pour que Spark puisse les lire
    /data/ref/                  tables de référence saisies à la main (data/ref/ du dépôt)
    /data/processed/<dataset>/  résultats (Parquet), copiés en CSV dans data/processed/<dataset>/

Deux modes, choisis par ADRAI_MODE (fichier .env à la racine) :
    test : périmètre = data/ref/villes.csv (4 villes de l'étude), rapide ;
    prod : périmètre = toutes les communes de France (référentiel tiré des contours IGN/Etalab).
Les résultats du mode prod vont dans /data/processed/france/ (HDFS) et data/processed/france/ (local),
pour ne jamais écraser ceux du mode test. Dans les deux modes, les "villes de l'étude" (croisement
avec la météo, qui ne couvre qu'elles) restent celles de data/ref/villes.csv.

<dataset> : dvf (DVF Etalab), dvfplus (DVF+ Cerema), stats_dvf (Statistiques DVF Etalab),
terralyse (contrôle), assurance. Les noms de résultats passés à ecrire() / lire_resultat()
s'écrivent donc "<dataset>/<table>".
"""

import os

from pyspark.sql import SparkSession

MODE = os.environ.get("ADRAI_MODE", "test").strip().lower()
if MODE not in ("test", "prod"):
    raise SystemExit(f"ADRAI_MODE doit valoir test ou prod (reçu : {MODE!r})")
PROD = MODE == "prod"
SOUS_DOSSIER = "/france" if PROD else ""

HDFS = os.environ.get("HDFS_URL", "hdfs://namenode:9000")
LOCAL_OUT = os.environ.get("ADRAI_LOCAL_OUT", "file:///opt/project/data/processed") + SOUS_DOSSIER

RAW = f"{HDFS}/data/raw"
STAGING = f"{HDFS}/data/staging"
REF = f"{HDFS}/data/ref"
PROCESSED = f"{HDFS}/data/processed{SOUS_DOSSIER}"

# Régions DVF+ lues en mode test (celles des 4 villes) ; en prod, toutes celles présentes dans HDFS.
# À garder alignées avec DVFPLUS_FILES_TEST de scripts/init.sh.
REGIONS_DVFPLUS_TEST = ("R011", "R053", "R076")
REGIONS_DVFPLUS = "*" if PROD else "{" + ",".join(REGIONS_DVFPLUS_TEST) + "}"

# En prod, une table de plus de CSV_LOCAL_MAX lignes reste dans HDFS (Parquet) sans copie CSV locale
CSV_LOCAL_MAX = 500_000


def session(nom):
    """SparkSession nommée adrai-<nom> ; le master est donné par spark-submit (--master)."""
    spark = SparkSession.builder.appName(f"adrai-{nom}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def lire_csv(spark, chemin, sep=","):
    """CSV avec en-tête, tout en texte : les codes INSEE gardent leurs zéros de tête."""
    return spark.read.option("header", True).option("sep", sep).csv(chemin)


def lire_villes_etude(spark):
    """Villes de l'étude météo × prix (data/ref/villes.csv), quel que soit le mode."""
    return lire_csv(spark, f"{REF}/villes.csv")


def lire_villes(spark):
    """Périmètre du mode : code_insee, nom, ville, code_commune_ville, code_departement.

    test : les villes de l'étude ; prod : toutes les communes (arrondissements pour Paris, Lyon, Marseille),
    produites par le job referentiel/communes_contours.py.
    """
    if PROD:
        return lire_resultat(spark, "referentiel/communes")
    return lire_villes_etude(spark)


def codes_villes_etude(spark):
    """Liste des code_commune_ville de l'étude (75056, 31555…), pour filtrer les tables en mode prod."""
    return [r.code_commune_ville for r in lire_villes_etude(spark).select("code_commune_ville").distinct().collect()]


def lire_resultat(spark, nom):
    return spark.read.parquet(f"{PROCESSED}/{nom}")


def ecrire(df, nom, csv_local=True):
    """Écrit un résultat en Parquet dans HDFS et, sauf données individuelles, en CSV local."""
    df.write.mode("overwrite").parquet(f"{PROCESSED}/{nom}")
    ecrit = df.sparkSession.read.parquet(f"{PROCESSED}/{nom}")
    n = ecrit.count()
    csv_local = csv_local and (not PROD or n <= CSV_LOCAL_MAX)
    if csv_local:
        ecrit.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{LOCAL_OUT}/{nom}")
    print(f"[adrai] écrit : {nom} ({n} lignes{'' if csv_local else ', HDFS seulement'})")
