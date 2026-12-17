"""Risques naturels par commune : arrêtés de catastrophe naturelle et exposition des ventes aux argiles.

Le risque ne se prédit pas ici, il se lit dans les données officielles :
    - les arrêtés Cat Nat (base GASPAR) disent combien de fois la commune a été reconnue sinistrée, par péril ;
    - la carte d'exposition au retrait-gonflement des argiles (RGA, Géorisques 2025) dit si un terrain est sur
      sol argileux. Croisée avec la position de chaque vente DVF+, elle donne la part des logements vendus
      exposés. Le RGA fissure surtout les maisons (fondations superficielles) : la part est aussi calculée
      pour les maisons seules.

Entrées (HDFS) :
    /data/raw/catnat/catnat.csv                 arrêtés par commune depuis 1982 (sans ligne d'en-tête)
    /data/staging/rga/rga_100m_<dep>.csv        cellules de 100 m exposées (cx;cy;niveau 1 faible, 2 moyen,
                                                3 fort), rastérisées par scripts/init.sh ; mode test : départements
                                                des 4 villes (Paris n'a pas de carte des argiles)
    dvfplus/ventes                              ventes du périmètre avec coordonnées Lambert 93 (job dvfplus)
    referentiel/communes

Sorties (HDFS /data/processed/risques/ en Parquet + CSV dans data/processed/risques/) :
    catnat_commune          nombre d'arrêtés par commune et par grand péril, total et depuis 2015, dernier arrêté
    catnat_commune_annee    nombre d'arrêtés par commune, année de l'événement et péril (frise du dashboard)
    argiles_commune         part des ventes 2014-2025 (et des maisons) en aléa argile moyen ou fort, par commune
"""

import sys
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # src/ : modules communs
from commun import RAW, STAGING, avec_zones, ecrire, lire_communes, lire_resultat, session  # noqa: E402
from prix.methode import MAISON  # noqa: E402

DEPUIS = 2015          # "arrêtés récents" : 10 dernières années d'événements
CELLULE_M = 100        # taille des cellules de la carte des argiles (scripts/init.sh)
VENTES_MIN = 20

# catnat.csv n'a pas de ligne d'en-tête : colonnes dans l'ordre du fichier (data.gouv, "Arrêtés de catastrophe
# naturelle par commune", rattachements EPCI / département / région / PETR / PNR ajoutés par le producteur)
COLONNES_CATNAT = ["id", "code_insee", "nom", "siren_epci", "nom_epci", "code_departement", "nom_departement",
                   "code_region", "code_petr", "nom_petr", "code_pnr", "nom_pnr", "peril", "date_debut", "date_fin",
                   "date_arrete"]


def peril(col):
    """Libellé GASPAR -> grand péril."""
    p = F.lower(col)
    return (F.when(p.contains("sécheresse") | p.contains("secheresse") | p.contains("réhydratation")
                   | p.contains("argile"), "secheresse")
            .when(p.contains("inond") | p.contains("coulée") | p.contains("submersion") | p.contains("nappe")
                  | p.contains("crue") | p.contains("ruissellement"), "inondation")
            .when(p.contains("mouvement") | p.contains("glissement") | p.contains("éboulement")
                  | p.contains("effondrement") | p.contains("affaissement") | p.contains("chute"), "mouvement_terrain")
            .otherwise("autre"))


def catnat(spark, communes):
    schema = StructType([StructField(c, StringType()) for c in COLONNES_CATNAT])
    brut = spark.read.option("sep", ";").option("header", False).schema(schema).csv(f"{RAW}/catnat/catnat.csv")
    arretes = (
        brut.where(F.col("code_insee").rlike(r"^[0-9AB]{5}$"))
        .select("code_insee", "peril", peril(F.col("peril")).alias("groupe"),
                F.to_date(F.substring("date_debut", 1, 10)).alias("debut"),
                F.to_date(F.substring("date_arrete", 1, 10)).alias("arrete"))
        .dropDuplicates()
    )
    print("[risques] libellés de péril -> groupe :")
    arretes.groupBy("peril", "groupe").count().orderBy(F.desc("count")).show(30, truncate=False)

    # Paris, Lyon, Marseille : les arrêtés sont au code de la ville entière ; ses arrondissements en héritent
    arr_plm = communes.where(F.col("code_insee") != F.col("code_commune_ville")).select("code_insee", "code_commune_ville")
    herites = arretes.withColumnRenamed("code_insee", "code_commune_ville").join(arr_plm, "code_commune_ville") \
        .drop("code_commune_ville")
    arretes = arretes.unionByName(herites).dropDuplicates()

    recent = F.year("debut") >= DEPUIS
    groupes = ["inondation", "secheresse", "mouvement_terrain", "autre"]
    par_commune = arretes.groupBy("code_insee").agg(
        F.count("*").alias("arretes_catnat"),
        F.sum(F.when(recent, 1).otherwise(0)).alias(f"arretes_depuis_{DEPUIS}"),
        *[F.sum(F.when(F.col("groupe") == g, 1).otherwise(0)).alias(f"arretes_{g}") for g in groupes],
        *[F.sum(F.when((F.col("groupe") == g) & recent, 1).otherwise(0)).alias(f"arretes_{g}_depuis_{DEPUIS}")
          for g in ("inondation", "secheresse")],
        F.max("arrete").alias("dernier_arrete"),
    )
    par_annee = arretes.groupBy("code_insee", F.year("debut").alias("annee"), "groupe").count() \
        .withColumnRenamed("count", "arretes")
    return par_commune, par_annee


def argiles(spark, communes):
    cellules = (
        spark.read.option("header", True).option("sep", ";").csv(f"{STAGING}/rga/*.csv")
        .select(F.col("cx").cast("long"), F.col("cy").cast("long"), F.col("niveau").cast("int"))
        .groupBy("cx", "cy").agg(F.max("niveau").alias("niveau"))   # bord commun à deux départements
    )
    # départements couverts par la carte : on ne compte que les ventes de ces départements
    couverts = [r.d for r in spark.read.option("header", True).option("sep", ";").csv(f"{STAGING}/rga/*.csv")
                .select(F.regexp_extract(F.input_file_name(), r"rga_100m_([0-9AB]+)\.csv", 1).alias("d")).distinct().collect()]
    print(f"[risques] carte des argiles : départements {sorted(couverts)}")
    ventes = (
        lire_resultat(spark, "dvfplus/ventes")
        .where(F.col("code_departement").isin(couverts) & F.col("x_l93").isNotNull())
        .select("code_insee", "type_logement",
                F.floor(F.col("x_l93") / CELLULE_M).cast("long").alias("cx"),
                F.floor(F.col("y_l93") / CELLULE_M).cast("long").alias("cy"))
        .join(cellules, ["cx", "cy"], "left")
        .withColumn("niveau", F.coalesce("niveau", F.lit(0)))
    )
    maison = F.col("type_logement") == MAISON

    def part(cond, base=F.lit(True)):
        return F.round(F.sum(F.when(base & cond, 1).otherwise(0)) * 100 / F.sum(F.when(base, 1).otherwise(0)), 1)

    moyen_fort = F.col("niveau") >= 2
    res = avec_zones(ventes, communes).groupBy("code_zone").agg(
        F.count("*").alias("ventes_geolocalisees"),
        F.sum(F.when(maison, 1).otherwise(0)).alias("maisons_geolocalisees"),
        part(moyen_fort).alias("part_ventes_argile_moyen_fort_pct"),
        part(F.col("niveau") == 3).alias("part_ventes_argile_fort_pct"),
        part(moyen_fort, maison).alias("part_maisons_argile_moyen_fort_pct"),
    ).withColumnRenamed("code_zone", "code_insee")
    for c in ("part_ventes_argile_moyen_fort_pct", "part_ventes_argile_fort_pct"):
        res = res.withColumn(c, F.when(F.col("ventes_geolocalisees") >= VENTES_MIN, F.col(c)))
    return res.withColumn("part_maisons_argile_moyen_fort_pct",
                          F.when(F.col("maisons_geolocalisees") >= VENTES_MIN, F.col("part_maisons_argile_moyen_fort_pct")))


def main():
    spark = session("risques")
    communes = lire_communes(spark)
    par_commune, par_annee = catnat(spark, communes)
    ecrire(par_commune.orderBy("code_insee"), "risques/catnat_commune")
    ecrire(par_annee.orderBy("code_insee", "annee", "groupe"), "risques/catnat_commune_annee")
    arg = argiles(spark, communes)
    ecrire(arg.orderBy("code_insee"), "risques/argiles_commune")
    arg.where(F.col("code_insee").isin("31555", "35238", "34172", "75056")).show()
    par_commune.where(F.col("code_insee").isin("31555", "35238", "34172", "75056", "75115")).show()
    spark.stop()


if __name__ == "__main__":
    main()
