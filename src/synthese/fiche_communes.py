"""Synthèse "où acheter" : une ligne par commune avec tous les indicateurs, plus les repères département et France.

C'est la base qui alimente la fiche commune du dashboard (et, plus tard, un éventuel modèle).
Quatre familles d'indicateurs, année de référence ANNEE_REF :
    prix et marché      prix au m² (tous, appartements, maisons), évolution depuis 2022, ventes pour 1 000 hab.,
                        loyers d'annonce et rendement locatif brut (loyer annuel / prix)
    coût de détention   taux de taxe foncière et sa hausse depuis 2021, part de passoires thermiques (DPE F-G),
                        coût d'énergie médian
    dynamique           évolution de la population, logements vacants, construction pour 1 000 habitants
    risques             arrêtés Cat Nat (tous, depuis 2015, inondation, sécheresse), part des ventes sur argile

Entrées : résultats des jobs dvfplus, dpe, fiscalite, loyers, demographie, risques, referentiel.
Sorties (HDFS /data/processed/synthese/ en Parquet + CSV dans data/processed/synthese/) :
    communes       une ligne par commune du périmètre (et par ville entière pour Paris, Lyon, Marseille)
    departements   médiane des communes de chaque département, pour chaque indicateur
    france         médiane de toutes les communes disponibles (en test : seulement ce que couvrent les données)

Les médianes de département et de France sont calculées sur les communes (une petite commune pèse autant
qu'une grande) : elles disent "où se situe cette commune parmi ses voisines", pas le prix moyen payé.
"""

import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # src/ : modules communs
from commun import ecrire, lire_communes, lire_resultat, lire_villes, session  # noqa: E402

ANNEE_REF = 2025
ANNEE_BASE_PRIX = 2022   # affichage à partir de 2022 (loyers ANIL depuis 2022)


def zones(spark):
    """Toutes les communes + Paris, Lyon, Marseille entières (niveau "ville")."""
    c = lire_communes(spark)
    villes = (c.where(F.col("code_insee") != F.col("code_commune_ville"))
              .groupBy("code_commune_ville").agg(F.first("ville").alias("nom"), F.first("code_departement").alias("code_departement"))
              .select(F.col("code_commune_ville").alias("code_insee"), "nom", "code_departement",
                      F.col("code_commune_ville"), F.lit("ville").alias("niveau")))
    return c.select("code_insee", "nom", "code_departement", "code_commune_ville", F.lit("commune").alias("niveau")) \
        .unionByName(villes)


def prix(spark):
    champs = ["prix_m2_median", "prix_m2_median_appartement", "prix_m2_median_maison", "ventes"]
    communes = lire_resultat(spark, "dvfplus/prix_m2_commune_annee").select("code_insee", "annee", *champs)
    villes = lire_resultat(spark, "dvfplus/prix_m2_ville_annee").select(
        F.col("code_commune_ville").alias("code_insee"), "annee", *champs)
    p = communes.unionByName(villes.join(communes.select("code_insee").distinct(), "code_insee", "left_anti"))
    ref = p.where(F.col("annee") == ANNEE_REF).select(
        "code_insee", F.col("prix_m2_median").alias("prix_m2"), F.col("prix_m2_median_appartement").alias("prix_m2_appartement"),
        F.col("prix_m2_median_maison").alias("prix_m2_maison"), F.col("ventes").alias(f"ventes_{ANNEE_REF}"))
    base = p.where(F.col("annee") == ANNEE_BASE_PRIX).select("code_insee", F.col("prix_m2_median").alias("prix_base"))
    return ref.join(base, "code_insee", "left").withColumn(
        f"evol_prix_{ANNEE_BASE_PRIX}_{ANNEE_REF}_pct", F.round((F.col("prix_m2") / F.col("prix_base") - 1) * 100, 1)
    ).drop("prix_base")


def loyers(spark, communes):
    l = lire_resultat(spark, "loyers/loyers_commune").where(F.col("annee") == ANNEE_REF)
    par_type = l.groupBy("code_insee").pivot("type_logement", ["Appartement", "Maison"]).agg(
        F.first("loyer_m2").alias("loyer"), F.first("niveau").alias("niveau"))
    par_type = par_type.select("code_insee", F.col("Appartement_loyer").alias("loyer_m2_appartement"),
                               F.col("Maison_loyer").alias("loyer_m2_maison"),
                               F.coalesce("Appartement_niveau", "Maison_niveau").alias("loyer_niveau_calcul"))
    # Paris, Lyon, Marseille entières : moyenne des arrondissements
    arr = communes.where(F.col("code_insee") != F.col("code_commune_ville")).select("code_insee", "code_commune_ville")
    villes = (par_type.join(arr, "code_insee").groupBy("code_commune_ville").agg(
        F.round(F.avg("loyer_m2_appartement"), 2).alias("loyer_m2_appartement"),
        F.round(F.avg("loyer_m2_maison"), 2).alias("loyer_m2_maison"))
        .withColumnRenamed("code_commune_ville", "code_insee").withColumn("loyer_niveau_calcul", F.lit("moyenne des arrondissements")))
    return par_type.unionByName(villes.join(par_type.select("code_insee"), "code_insee", "left_anti"))


def taxe(spark, communes):
    t = lire_resultat(spark, "fiscalite/taxe_fonciere_commune").where(F.col("annee") == ANNEE_REF).select(
        "code_insee", "taux_tfb_pct", F.col("evol_tfb_pts").alias(f"evol_tfb_2021_{ANNEE_REF}_pts"), "taux_teom_pct")
    # arrondissements : taux de la ville
    arr = communes.where(F.col("code_insee") != F.col("code_commune_ville")).select("code_insee", "code_commune_ville")
    herite = arr.join(t.withColumnRenamed("code_insee", "code_commune_ville"), "code_commune_ville").drop("code_commune_ville")
    return t.unionByName(herite.join(t.select("code_insee"), "code_insee", "left_anti"))


def main():
    spark = session("synthese")
    communes = lire_communes(spark)
    z = zones(spark)
    dpe = lire_resultat(spark, "dpe/dpe_commune").select(
        "code_insee", "dpe", "part_fg_pct", "part_fg_maisons_pct", "part_fg_appartements_pct", "part_ab_pct",
        "conso_kwhep_m2_median", "cout_energie_annuel_median_eur")
    dyn = lire_resultat(spark, "demographie/dynamique_commune")
    cat = lire_resultat(spark, "risques/catnat_commune").withColumnRenamed("dernier_arrete", "dernier_arrete_catnat")
    arg = lire_resultat(spark, "risques/argiles_commune").select(
        "code_insee", "part_ventes_argile_moyen_fort_pct", "part_maisons_argile_moyen_fort_pct", "ventes_geolocalisees")

    tout = z
    for source in (prix(spark), loyers(spark, communes), taxe(spark, communes), dpe, dyn, cat, arg):
        # chaque source n'apporte que ses indicateurs : nom, département… viennent du référentiel
        tout = tout.join(source.select([c for c in source.columns if c == "code_insee" or c not in tout.columns]),
                         "code_insee", "left")
    tout = (
        tout
        .withColumn("rendement_brut_appartement_pct",
                    F.round(F.col("loyer_m2_appartement") * 12 * 100 / F.col("prix_m2_appartement"), 2))
        .withColumn("rendement_brut_maison_pct", F.round(F.col("loyer_m2_maison") * 12 * 100 / F.col("prix_m2_maison"), 2))
        .withColumn("ventes_pour_1000_hab", F.round(F.col(f"ventes_{ANNEE_REF}") * 1000 / F.col("population_2022"), 2))
        .withColumn("annee_reference", F.lit(ANNEE_REF))
        .cache()
    )

    perimetre = lire_villes(spark).select("code_insee").union(lire_villes(spark).select("code_commune_ville")).distinct()
    ecrire(tout.join(perimetre, "code_insee").orderBy("code_insee"), "synthese/communes")

    indicateurs = [c for c, t in tout.dtypes if t in ("int", "bigint", "double") and c not in ("annee_reference",)]
    communes_seules = tout.where(F.col("niveau") == "commune")   # sans doubler Paris, Lyon, Marseille
    medianes = [F.round(F.median(c), 2).alias(c) for c in indicateurs]
    dep = communes_seules.groupBy("code_departement").agg(F.count("*").alias("communes"), *medianes)
    ecrire(dep.orderBy("code_departement"), "synthese/departements")
    fr = communes_seules.agg(F.count("*").alias("communes"), *medianes)
    ecrire(fr, "synthese/france")

    tout.join(perimetre, "code_insee").where(F.col("code_insee").isin("75056", "31555", "35238", "34172")).select(
        "nom", "prix_m2", "loyer_m2_appartement", "rendement_brut_appartement_pct", "taux_tfb_pct", "part_fg_pct",
        "evol_pop_2016_2022_pct_an", "construction_pour_1000_hab", "arretes_catnat", "part_maisons_argile_moyen_fort_pct",
    ).show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
