"""Prix médian au m² par commune et par année, calculé avec Spark depuis les DVF brutes.

Entrées (HDFS) :
    /data/raw/dvf/<année>/full.csv.gz     DVF géolocalisées (une ligne par local ou parcelle)
    /data/ref/villes.csv                  périmètre (codes INSEE, arrondissements de Paris compris)
    /data/raw/terralyse/...series...csv   agrégat Terralyse, pour contrôler nos chiffres

Sorties (HDFS, Parquet + copie CSV locale dans data/processed/) :
    prix_m2_commune_annee   clé code_insee × annee (arrondissements pour Paris/Lyon/Marseille)
    prix_m2_ville_annee     clé code_commune_ville × annee (Paris = 75056, etc.), pour joindre GASPAR
    controle_terralyse      écart entre notre médiane et celle de Terralyse

Méthode (alignée sur Terralyse) :
    - une vente = un acte (id_mutation) ; on garde les actes "Vente" (ancien) et
      "Vente en l'état futur d'achèvement" (neuf, compté à part) ;
    - on ne garde que les actes portant sur exactement UN logement (maison ou appartement),
      dépendances autorisées, aucun autre local, une seule valeur foncière ;
    - prix_m2 = valeur_fonciere / surface_reelle_bati du logement ;
    - filtres : surface 20-500 m², prix 1 000-50 000 €/m² ;
    - médiane exacte ; laissée vide sous 5 ventes.

Option : --france pour calculer toutes les communes (pas seulement le périmètre).
"""

import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

HDFS = os.environ.get("HDFS_URL", "hdfs://namenode:9000")
LOCAL_OUT = "file:///opt/project/data/processed"
MIN_VENTES = 5

VENTE = "Vente"
VEFA = "Vente en l'état futur d'achèvement"
LOGEMENTS = ["Maison", "Appartement"]


def lire_dvf(spark):
    # Tout est lu en texte (pas d'inférence) : les codes INSEE gardent leurs zéros de tête.
    dvf = spark.read.option("header", True).csv(f"{HDFS}/data/raw/dvf/*/full.csv.gz")
    return (
        dvf.select(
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
        actes.where(
            (F.col("nb_logements") == 1) & (F.col("nb_autres") == 0) & (F.col("nb_valeurs") == 1)
        )
        .withColumn("prix_m2", F.col("valeur_fonciere") / F.col("surface"))
        .where(F.col("surface").between(20, 500) & F.col("prix_m2").between(1000, 50000))
        .withColumn("annee", F.year(F.to_date("date_mutation")))
        .withColumn("neuf", F.col("nature_mutation") == VEFA)
        .select("code_insee", "annee", "type_logement", "neuf", "prix_m2")
    )


def mediane_si_assez(cond):
    """Médiane des prix_m2 vérifiant cond, vide sous MIN_VENTES ventes."""
    n = F.sum(F.when(cond, 1).otherwise(0))
    return F.when(n >= MIN_VENTES, F.median(F.when(cond, F.col("prix_m2")))), n


def agreger(ventes, cle):
    ancien = ~F.col("neuf")
    appart = ancien & (F.col("type_logement") == "Appartement")
    maison = ancien & (F.col("type_logement") == "Maison")
    neuf = F.col("neuf")
    m_all, n_all = mediane_si_assez(ancien)
    m_app, n_app = mediane_si_assez(appart)
    m_mai, n_mai = mediane_si_assez(maison)
    m_neuf, n_neuf = mediane_si_assez(neuf)
    return (
        ventes.groupBy(cle, "annee")
        .agg(
            F.round(m_all).cast("int").alias("prix_m2_median"),
            F.round(m_app).cast("int").alias("prix_m2_median_appartement"),
            F.round(m_mai).cast("int").alias("prix_m2_median_maison"),
            F.round(m_neuf).cast("int").alias("prix_m2_median_neuf"),
            n_all.alias("ventes"),
            n_app.alias("ventes_appartements"),
            n_mai.alias("ventes_maisons"),
            n_neuf.alias("ventes_neuf"),
        )
    )


def ecrire(df, nom):
    df.write.mode("overwrite").parquet(f"{HDFS}/data/processed/{nom}")
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{LOCAL_OUT}/{nom}")
    print(f"[prix] écrit : {nom} ({df.count()} lignes)")


def main():
    france = "--france" in sys.argv
    spark = SparkSession.builder.appName("adrai-prix-dvf").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    villes = spark.read.option("header", True).csv(f"{HDFS}/data/ref/villes.csv")
    dvf = lire_dvf(spark)
    if not france:
        # Filtre précoce : on ne garde que les lignes du périmètre avant les agrégations.
        dvf = dvf.join(F.broadcast(villes.select(F.col("code_insee").alias("code_commune"))), "code_commune")

    ventes = ventes_logement(dvf).cache()

    par_commune = agreger(ventes, "code_insee")
    if not france:
        par_commune = par_commune.join(villes, "code_insee", "left")
    par_commune = par_commune.orderBy("code_insee", "annee")
    ecrire(par_commune, "prix_m2_commune_annee")

    par_ville = (
        agreger(ventes.join(F.broadcast(villes), "code_insee"), "code_commune_ville")
        .join(villes.select("code_commune_ville", "ville", "code_departement").distinct(), "code_commune_ville")
        .orderBy("ville", "annee")
    )
    ecrire(par_ville, "prix_m2_ville_annee")

    terralyse = spark.read.option("header", True).csv(
        f"{HDFS}/data/raw/terralyse/prix-immobilier-communes-series-2014-2025.csv"
    ).select(
        "code_insee",
        F.col("annee").cast("int").alias("annee"),
        F.col("prix_m2_median").cast("int").alias("prix_m2_terralyse"),
        F.col("ventes").cast("int").alias("ventes_terralyse"),
    )
    controle = (
        par_commune.select("code_insee", "annee", "prix_m2_median", "ventes")
        .join(terralyse, ["code_insee", "annee"], "inner")
        .withColumn("ecart_pct", F.round(100 * (F.col("prix_m2_median") / F.col("prix_m2_terralyse") - 1), 1))
        .orderBy("code_insee", "annee")
    )
    ecrire(controle, "controle_terralyse")
    controle.select(
        F.count("*").alias("lignes"),
        F.round(F.avg(F.abs("ecart_pct")), 2).alias("ecart_abs_moyen_pct"),
        F.max(F.abs("ecart_pct")).alias("ecart_abs_max_pct"),
    ).show()

    spark.stop()


if __name__ == "__main__":
    main()
