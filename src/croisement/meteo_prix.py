"""Croisement des trois axes : épisodes météo (partie NOAA), prix immobiliers, prime d'assurance estimée.

Entrées (HDFS, lecture seule) :
    /noaa/resultats/episodes, /noaa/resultats/jours_extremes   produits par work/evenements.py (partie météo)
    /data/processed/dvfplus/prix_m2_ville_annee                prix annuels par ville (DVF+)
    /data/processed/stats_dvf/prix_mensuel_commune             prix et ventes mensuels (Statistiques DVF)
    /data/processed/assurance/prix_assurance_ville_annee       prime estimée

Sorties (HDFS /data/processed/croisement/ + CSV dans data/processed/croisement/) :
    ville_annee          ville × année 2021-2025 : prix, évolution, jours d'épisodes par type, prime estimée
    correlations         corrélation entre jours d'épisodes et évolution du prix, même année et année suivante
    episodes_prix        pour chaque épisode marquant : prix et ventes 3 mois avant / 3 mois après
    effet_episodes       moyenne par type d'épisode, comparée à l'évolution "normale" sur 3 mois de la ville
                         pour le même mois calendaire (retire l'effet de saison)
    prix_mensuel_meteo   série mensuelle par ville avec le nombre d'épisodes du mois (pour les graphiques)

Limites, à rappeler à chaque lecture : 4 villes × 5 ans (n ≤ 20), une station météo par ville,
GSOD/ISD (orage, grêle, neige, tempête) incomplets après le 24/08/2025, prime = estimation.
Une corrélation ne dit rien de la causalité.
"""

import sys
from functools import reduce
from pathlib import Path

from pyspark.sql import Window
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # src/ : modules communs
from commun import HDFS, codes_villes_etude, ecrire, lire_resultat, session  # noqa: E402

METEO = f"{HDFS}/noaa/resultats"
ANNEES = (2021, 2025)            # période commune météo (NOAA) et prix annuels complets
TYPES = ["canicule", "secheresse", "fortes_pluies", "tempete", "orage", "grele", "neige", "grand_froid"]
TYPES_MARQUANTS = ["canicule", "fortes_pluies", "tempete"]   # épisodes datés étudiés mois par mois
FENETRE_MOIS = 3


def etude(spark, nom):
    """Table de résultats restreinte aux villes de l'étude (en mode prod, les tables couvrent toute la France)."""
    return lire_resultat(spark, nom).where(F.col("code_commune_ville").isin(codes_villes_etude(spark)))


def table_ville_annee(spark):
    jours = spark.read.parquet(f"{METEO}/jours_extremes")
    par_type = jours.groupBy("ville", "annee").pivot("type", TYPES).agg(F.countDistinct("date"))
    par_type = par_type.select("ville", "annee", *[F.coalesce(F.col(t), F.lit(0)).alias(f"jours_{t}") for t in TYPES])
    # jours avec au moins un phénomène dangereux, hors sécheresse (même définition que work/agregats.py)
    dangereux = (
        jours.where(F.col("type") != "secheresse").groupBy("ville", "annee")
        .agg(F.countDistinct("date").alias("jours_dangereux"))
    )

    prix = etude(spark, "dvfplus/prix_m2_ville_annee")
    w = Window.partitionBy("ville").orderBy("annee")
    prix = (
        prix.select("ville", "annee", "prix_m2_median", "ventes")
        .withColumn("evol_prix_pct", F.round(100 * (F.col("prix_m2_median") / F.lag("prix_m2_median").over(w) - 1), 1))
        # année suivante : seulement si elle est complète (2026 n'a qu'un semestre)
        .withColumn("evol_prix_annee_suivante_pct", F.when(
            F.lead("annee").over(w) <= ANNEES[1],
            F.round(100 * (F.lead("prix_m2_median").over(w) / F.col("prix_m2_median") - 1), 1)))
    )
    prime = etude(spark, "assurance/prix_assurance_ville_annee").select(
        "ville", "annee", "prime_estimee_eur", "indice_prime_national")

    return (
        prix.where(F.col("annee").between(*ANNEES))
        .join(par_type, ["ville", "annee"], "left")
        .join(dangereux, ["ville", "annee"], "left")
        .join(prime, ["ville", "annee"], "left")
        .na.fill(0, [f"jours_{t}" for t in TYPES] + ["jours_dangereux"])
        .orderBy("ville", "annee")
    )


def correlations(ville_annee):
    """Pearson brut, et "intra-ville" (écarts à la moyenne de chaque ville, qui retire l'effet du niveau de la ville)."""
    indicateurs = ["jours_dangereux"] + [f"jours_{t}" for t in TYPES_MARQUANTS + ["secheresse"]]
    cibles = {"meme_annee": "evol_prix_pct", "annee_suivante": "evol_prix_annee_suivante_pct"}
    w = Window.partitionBy("ville")
    lignes = []
    for ind in indicateurs:
        for decalage, cible in cibles.items():
            lignes.append(
                ville_annee.where(F.col(cible).isNotNull())
                .select(
                    F.lit(ind).alias("indicateur"), F.lit(decalage).alias("decalage"),
                    F.col(ind).cast("double").alias("x"), F.col(cible).alias("y"),
                    (F.col(ind) - F.avg(ind).over(w)).alias("x_c"), (F.col(cible) - F.avg(cible).over(w)).alias("y_c"),
                )
            )
    long = reduce(lambda a, b: a.unionByName(b), lignes)
    return (
        long.groupBy("indicateur", "decalage")
        .agg(
            F.count("*").alias("n"),
            F.round(F.corr("x", "y"), 2).alias("r_brut"),
            F.round(F.corr("x_c", "y_c"), 2).alias("r_intra_ville"),
        )
        .orderBy("indicateur", "decalage")
    )


def effet_episodes(spark):
    mensuel = (
        etude(spark, "stats_dvf/prix_mensuel_commune").where(F.col("niveau") == "ville")
        .select("ville", "annee", "mois", "annee_mois",
                F.col("med_prix_m2_apt_maison").alias("prix"), F.col("nb_ventes_apt_maison").alias("ventes"))
        .withColumn("idx", F.col("annee") * 12 + F.col("mois"))
    )
    avant = Window.partitionBy("ville").orderBy("idx").rangeBetween(-FENETRE_MOIS, -1)
    apres = Window.partitionBy("ville").orderBy("idx").rangeBetween(1, FENETRE_MOIS)
    mensuel = (
        mensuel
        .withColumn("prix_avant", F.when(F.count("prix").over(avant) == FENETRE_MOIS, F.avg("prix").over(avant)))
        .withColumn("prix_apres", F.when(F.count("prix").over(apres) == FENETRE_MOIS, F.avg("prix").over(apres)))
        .withColumn("ventes_avant", F.when(F.count("ventes").over(avant) == FENETRE_MOIS, F.avg("ventes").over(avant)))
        .withColumn("ventes_apres", F.when(F.count("ventes").over(apres) == FENETRE_MOIS, F.avg("ventes").over(apres)))
        .withColumn("evol_prix_3m_pct", F.round(100 * (F.col("prix_apres") / F.col("prix_avant") - 1), 2))
        .withColumn("evol_ventes_3m_pct", F.round(100 * (F.col("ventes_apres") / F.col("ventes_avant") - 1), 1))
    )
    # "normale" : évolution moyenne sur 3 mois de la ville pour le MÊME mois calendaire, toutes années confondues.
    # Retire l'effet de saison (les canicules tombent toujours en été, quand les prix ont leur propre cycle).
    normale = mensuel.groupBy("ville", "mois").agg(
        F.avg("evol_prix_3m_pct").alias("normale_prix_3m_pct"),
        F.avg("evol_ventes_3m_pct").alias("normale_ventes_3m_pct"),
    )

    episodes = (
        spark.read.parquet(f"{METEO}/episodes").where(F.col("type").isin(TYPES_MARQUANTS))
        .withColumn("idx", F.year("debut") * 12 + F.month("debut"))
        .select("ville", "type", F.col("debut").cast("string").alias("debut"), "duree", "intensite", "idx")
    )
    par_episode = (
        episodes.join(mensuel.select("ville", "idx", "mois", "annee_mois", "evol_prix_3m_pct", "evol_ventes_3m_pct"),
                      ["ville", "idx"])
        .join(normale, ["ville", "mois"])
        .where(F.col("evol_prix_3m_pct").isNotNull())
        .withColumn("ecart_prix_vs_normale_pts", F.round(F.col("evol_prix_3m_pct") - F.col("normale_prix_3m_pct"), 2))
        .withColumn("ecart_ventes_vs_normale_pts", F.round(F.col("evol_ventes_3m_pct") - F.col("normale_ventes_3m_pct"), 1))
        .drop("idx", "mois", "normale_prix_3m_pct", "normale_ventes_3m_pct")
        .orderBy("debut")
    )
    synthese = (
        # plusieurs épisodes du même type dans le même mois d'une ville = une seule observation
        par_episode.dropDuplicates(["ville", "type", "annee_mois"]).groupBy("type")
        .agg(
            F.count("*").alias("n_mois_avec_episode"),
            F.round(F.avg("ecart_prix_vs_normale_pts"), 2).alias("ecart_prix_moyen_pts"),
            F.round(F.stddev("ecart_prix_vs_normale_pts"), 2).alias("ecart_prix_ecart_type"),
            F.round(F.avg("ecart_ventes_vs_normale_pts"), 1).alias("ecart_ventes_moyen_pts"),
        )
        .orderBy("type")
    )

    # série mensuelle pour les graphiques : prix, ventes et épisodes marquants du mois
    ep_mois = episodes.groupBy("ville", "idx").pivot("type", TYPES_MARQUANTS).count()
    serie = (
        mensuel.join(ep_mois, ["ville", "idx"], "left")
        .select("ville", "annee_mois", "annee", "mois", "prix", "ventes",
                *[F.coalesce(F.col(t), F.lit(0)).alias(f"episodes_{t}") for t in TYPES_MARQUANTS])
        .orderBy("ville", "annee_mois")
    )
    return par_episode, synthese, serie


def main():
    spark = session("croisement-meteo-prix")

    ville_annee = table_ville_annee(spark).cache()
    ecrire(ville_annee, "croisement/ville_annee")
    corr = correlations(ville_annee)
    ecrire(corr, "croisement/correlations")
    corr.show(truncate=False)

    par_episode, synthese, serie = effet_episodes(spark)
    ecrire(par_episode, "croisement/episodes_prix")
    ecrire(synthese, "croisement/effet_episodes")
    ecrire(serie, "croisement/prix_mensuel_meteo")
    synthese.show(truncate=False)
    par_episode.show(60, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
