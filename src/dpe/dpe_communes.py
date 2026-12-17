"""Performance énergétique des logements par commune, depuis les DPE de l'ADEME (depuis juillet 2021).

Pour un acheteur, une passoire thermique (étiquette F ou G) coûte cher à chauffer et devient difficile à louer :
la loi Climat et résilience interdit progressivement la mise en location des logements G, puis F, puis E.

Entrées (HDFS) :
    /data/raw/dpe/dpe_<département>.csv     extrait de l'API ADEME par scripts/init.sh (colonnes choisies) ;
                                             mode test : départements des 4 villes, prod : toute la France
    referentiel/communes                    pour rattacher les arrondissements à leur ville

Sorties (HDFS /data/processed/dpe/ en Parquet + CSV dans data/processed/dpe/) :
    dpe_commune          une ligne par commune (et par ville entière pour Paris, Lyon, Marseille) :
                         nombre de DPE par étiquette A à G, part de F-G (tous, maisons, appartements),
                         consommation et coût d'énergie médians
    dpe_commune_annee    part de F-G par commune et par année du diagnostic
    dpe_departement      mêmes indicateurs par département, pour comparer une commune à son département

Méthode : un DPE = un diagnostic (numero_dpe unique) d'une maison ou d'un appartement. Le DPE n'est obligatoire
qu'à la vente ou à la location : la base décrit les logements mis sur le marché depuis 2021, pas tout le parc.
Indicateurs laissés vides sous DPE_MIN diagnostics.
"""

import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # src/ : modules communs
from commun import RAW, avec_zones, ecrire, lire_communes, nombre, session  # noqa: E402

DPE_MIN = 20
ETIQUETTES = ["A", "B", "C", "D", "E", "F", "G"]
TYPES = {"maison": "Maison", "appartement": "Appartement"}


def diagnostics(spark):
    brut = spark.read.option("header", True).csv(f"{RAW}/dpe/*.csv")
    return (
        brut.where(F.col("type_batiment").isin(*TYPES) & F.col("etiquette_dpe").isin(*ETIQUETTES)
                   & F.col("code_insee_ban").isNotNull())
        .dropDuplicates(["numero_dpe"])
        .select(
            F.col("code_insee_ban").alias("code_insee"),
            F.col("code_departement_ban").alias("code_departement"),
            F.year(F.to_date("date_etablissement_dpe")).alias("annee"),
            F.when(F.col("type_batiment") == "maison", "Maison").otherwise("Appartement").alias("type_logement"),
            F.col("etiquette_dpe").alias("etiquette"),
            nombre("surface_habitable_logement").alias("surface"),
            nombre("conso_5_usages_par_m2_ep").alias("conso_m2"),
            nombre("cout_total_5_usages").alias("cout_energie"),
        )
    )


def indicateurs(df, cle):
    """Agrégats par clé : comptes par étiquette, parts F-G, médianes."""
    fg = F.col("etiquette").isin("F", "G")
    n = F.count("*")

    def part(cond, base=F.lit(True)):
        return F.round(F.sum(F.when(base & cond, 1).otherwise(0)) * 100 / F.sum(F.when(base, 1).otherwise(0)), 1)

    maison, appart = F.col("type_logement") == "Maison", F.col("type_logement") == "Appartement"
    return df.groupBy(*cle).agg(
        n.alias("dpe"),
        *[F.sum(F.when(F.col("etiquette") == e, 1).otherwise(0)).alias(f"dpe_{e.lower()}") for e in ETIQUETTES],
        part(fg).alias("part_fg_pct"),
        part(F.col("etiquette") == "G").alias("part_g_pct"),
        part(F.col("etiquette").isin("A", "B")).alias("part_ab_pct"),
        F.sum(F.when(maison, 1).otherwise(0)).alias("dpe_maisons"),
        part(fg, maison).alias("part_fg_maisons_pct"),
        F.sum(F.when(appart, 1).otherwise(0)).alias("dpe_appartements"),
        part(fg, appart).alias("part_fg_appartements_pct"),
        F.round(F.median("conso_m2")).cast("int").alias("conso_kwhep_m2_median"),
        F.round(F.median("cout_energie")).cast("int").alias("cout_energie_annuel_median_eur"),
    )


def masquer_petits(df):
    """Parts et médianes vides sous DPE_MIN diagnostics (comptes gardés)."""
    for c in df.columns:
        if c.startswith(("part_", "conso_", "cout_")):
            base = "dpe_maisons" if "maisons" in c else "dpe_appartements" if "appartements" in c else "dpe"
            df = df.withColumn(c, F.when(F.col(base) >= DPE_MIN, F.col(c)))
    return df


def main():
    spark = session("dpe")
    communes = lire_communes(spark)
    dpe = avec_zones(diagnostics(spark), communes).cache()
    noms = communes.select(F.col("code_insee").alias("code_zone"), "nom").unionByName(
        communes.where(F.col("code_insee") != F.col("code_commune_ville"))
        .select(F.col("code_commune_ville").alias("code_zone"), F.col("ville").alias("nom")).distinct())

    par_commune = masquer_petits(indicateurs(dpe, ["code_zone"])).join(noms, "code_zone", "left")
    ecrire(par_commune.withColumnRenamed("code_zone", "code_insee").orderBy("code_insee"), "dpe/dpe_commune")

    par_annee = masquer_petits(indicateurs(dpe, ["code_zone", "annee"]))
    ecrire(par_annee.withColumnRenamed("code_zone", "code_insee").select(
        "code_insee", "annee", "dpe", "part_fg_pct", "part_fg_maisons_pct", "part_fg_appartements_pct",
        "cout_energie_annuel_median_eur").orderBy("code_insee", "annee"), "dpe/dpe_commune_annee")

    # département : une ligne par diagnostic (sans le doublement arrondissement / ville)
    par_dep = masquer_petits(indicateurs(dpe.where(F.col("code_zone") == F.col("code_insee")), ["code_departement"]))
    ecrire(par_dep.orderBy("code_departement"), "dpe/dpe_departement")

    par_dep.select("code_departement", "dpe", "part_fg_pct", "part_fg_maisons_pct", "part_fg_appartements_pct",
                   "cout_energie_annuel_median_eur").orderBy("code_departement").show(20)
    spark.stop()


if __name__ == "__main__":
    main()
