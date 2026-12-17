"""Dynamique des communes : population (INSEE) et construction de logements (Sitadel).

Une commune qui gagne des habitants sans construire beaucoup soutient les prix ; une commune qui perd des
habitants, avec beaucoup de logements vacants, est un marché où revendre peut être long.

Entrées (HDFS) :
    /data/staging/population/*.CSV      recensement, séries historiques 2022 (base-cc-serie-historique, ;)
    /data/raw/sitadel/logements_autorises_commences_communes.csv   SDES, mensuel par commune depuis 2002

Sorties (HDFS /data/processed/demographie/ en Parquet + CSV dans data/processed/demographie/) :
    population_commune          population 2011, 2016, 2022, évolution annuelle moyenne, logements,
                                part de logements vacants et de résidences secondaires (Paris, Lyon,
                                Marseille : arrondissements et ville entière)
    construction_commune_annee  logements autorisés et commencés par commune et par année
    dynamique_commune           synthèse : évolution de la population 2016-2022, logements commencés pour
                                1 000 habitants par an (moyenne 2020-2024)
"""

import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # src/ : modules communs
from commun import RAW, STAGING, avec_zones, ecrire, lire_communes, lire_csv, nombre, session  # noqa: E402

ANNEES_CONSTRUCTION = (2020, 2024)   # années complètes pour la moyenne de construction


def evol_annuelle(fin, debut, annees):
    """Taux de variation annuel moyen, en %."""
    return F.round((F.pow(F.col(fin) / F.col(debut), 1.0 / annees) - 1) * 100, 2)


def main():
    spark = session("demographie")
    communes = lire_communes(spark)

    rp = lire_csv(spark, f"{STAGING}/population/base-cc-serie-historique-*", sep=";")
    pop = rp.select(
        F.col("CODGEO").alias("code_insee"),
        *[nombre(c).alias(a) for c, a in [
            ("P11_POP", "population_2011"), ("P16_POP", "population_2016"), ("P22_POP", "population_2022"),
            ("P22_LOG", "logements_2022"), ("P22_RP", "residences_principales_2022"),
            ("P22_RSECOCC", "residences_secondaires_2022"), ("P22_LOGVAC", "logements_vacants_2022")]],
    )
    # Le recensement publie Paris, Lyon, Marseille deux fois (ville entière ET arrondissements) : on garde les
    # arrondissements, avec_zones reconstitue la ville entière (sinon elle compterait double).
    villes_plm = communes.where(F.col("code_insee") != F.col("code_commune_ville")) \
        .select(F.col("code_commune_ville").alias("code_insee")).distinct()
    pop = pop.join(villes_plm, "code_insee", "left_anti")
    somme = [F.sum(c).alias(c) for c in pop.columns if c != "code_insee"]
    population = (
        avec_zones(pop, communes).groupBy("code_zone").agg(*somme)
        .withColumnRenamed("code_zone", "code_insee")
        .withColumn("evol_pop_2011_2016_pct_an", evol_annuelle("population_2016", "population_2011", 5))
        .withColumn("evol_pop_2016_2022_pct_an", evol_annuelle("population_2022", "population_2016", 6))
        .withColumn("part_vacants_pct", F.round(F.col("logements_vacants_2022") * 100 / F.col("logements_2022"), 1))
        .withColumn("part_residences_secondaires_pct",
                    F.round(F.col("residences_secondaires_2022") * 100 / F.col("logements_2022"), 1))
    )
    ecrire(population.orderBy("code_insee"), "demographie/population_commune")

    sitadel = lire_csv(spark, f"{RAW}/sitadel/logements_autorises_commences_communes.csv", sep=";")
    construction = (
        avec_zones(sitadel.where(F.col("TYPE_LGT") == "Tous Logements").select(
            F.col("CODE_INSEE").alias("code_insee"), F.col("ANNEE").cast("int").alias("annee"),
            F.col("LOG_AUT").cast("int").alias("aut"), F.col("LOG_COM").cast("int").alias("com")), communes)
        .groupBy("code_zone", "annee")
        .agg(F.sum("aut").alias("logements_autorises"), F.sum("com").alias("logements_commences"))
        .withColumnRenamed("code_zone", "code_insee")
    )
    ecrire(construction.orderBy("code_insee", "annee"), "demographie/construction_commune_annee")

    debut, fin = ANNEES_CONSTRUCTION
    moyenne = construction.where(F.col("annee").between(debut, fin)).groupBy("code_insee").agg(
        (F.sum("logements_commences") / (fin - debut + 1)).alias("logements_commences_par_an"))
    dynamique = (
        population.select("code_insee", "population_2022", "evol_pop_2016_2022_pct_an", "part_vacants_pct",
                          "part_residences_secondaires_pct")
        .join(moyenne, "code_insee", "left")
        .withColumn("logements_commences_par_an", F.round("logements_commences_par_an", 1))
        .withColumn("construction_pour_1000_hab", F.round(
            F.col("logements_commences_par_an") * 1000 / F.col("population_2022"), 2))
    )
    ecrire(dynamique.orderBy("code_insee"), "demographie/dynamique_commune")
    dynamique.where(F.col("code_insee").isin("75056", "75115", "31555", "35238", "34172")).show()
    spark.stop()


if __name__ == "__main__":
    main()
