"""Référentiel géographique : communes et départements de France, avec leurs contours.

Entrées (HDFS, téléchargées par init.sh, tels quels) :
    /data/raw/contours/communes-100m.geojson.gz       contours des communes (IGN Admin Express, Etalab)
    /data/raw/contours/departements-100m.geojson.gz   contours des départements
Sorties (/data/processed[/france]/referentiel/) :
    communes               périmètre France : code_insee, nom, ville, code_commune_ville, code_departement
                           (arrondissements pour Paris, Lyon, Marseille, comme data/ref/villes.csv)
    departements           code_departement, nom_departement
    contours_communes      code_insee, nom, code_departement, geometrie (GeoJSON) - pour la carte
    contours_departements  code_departement, nom_departement, geometrie (GeoJSON)

Un GeoJSON est un seul gros objet JSON : on le lit en texte entier puis on le découpe en une ligne par
entité (commune ou département). Les géométries restent en texte GeoJSON, que la carte relit telles quelles.
"""

import json
import sys
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql import types as T

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # src/ : modules communs
from commun import RAW, ecrire, session  # noqa: E402

CONTOURS = f"{RAW}/contours"
SCHEMA = T.StructType([
    T.StructField("code", T.StringType()), T.StructField("nom", T.StringType()),
    T.StructField("code_departement", T.StringType()), T.StructField("plm", T.BooleanType()),
    T.StructField("commune_parent", T.StringType()), T.StructField("geometrie", T.StringType()),
])


def entites(texte):
    for f in json.loads(texte)["features"]:
        p = f["properties"]
        yield (p["code"], p["nom"], p.get("departement", p["code"]), bool(p.get("plm", False)),
               p.get("commune"), json.dumps(f["geometry"], separators=(",", ":")))


def lire_geojson(spark, fichier):
    texte = spark.read.option("wholetext", True).text(f"{CONTOURS}/{fichier}")
    return spark.createDataFrame(texte.rdd.flatMap(lambda r: entites(r.value)), SCHEMA)


def main():
    spark = session("referentiel-communes")

    communes = lire_geojson(spark, "communes-100m.geojson.gz").cache()
    departements = lire_geojson(spark, "departements-100m.geojson.gz").select(
        "code_departement", F.col("nom").alias("nom_departement"), "geometrie")

    # Paris, Lyon, Marseille : la commune "mère" est remplacée par ses arrondissements (codes utilisés par DVF)
    meres = communes.where("plm").select(F.col("code").alias("commune_parent"), F.col("nom").alias("nom_parent"))
    perimetre = (
        communes.where(~F.col("plm"))
        .join(meres, "commune_parent", "left")
        .select(
            F.col("code").alias("code_insee"), "nom",
            F.coalesce("nom_parent", "nom").alias("ville"),
            F.coalesce("commune_parent", "code").alias("code_commune_ville"),
            "code_departement",
        )
        .orderBy("code_insee")
    )
    ecrire(perimetre, "referentiel/communes")
    ecrire(departements.select("code_departement", "nom_departement").orderBy("code_departement"),
           "referentiel/departements")
    ecrire(communes.where(~F.col("plm")).select(F.col("code").alias("code_insee"), "nom", "code_departement", "geometrie"),
           "referentiel/contours_communes", csv_local=False)
    ecrire(departements, "referentiel/contours_departements", csv_local=False)
    spark.stop()


if __name__ == "__main__":
    main()
