"""Spark Structured Streaming : état des cours d'eau en temps réel, à partir du topic Kafka "hubeau_hauteurs".

À chaque micro-lot (toutes les 2 minutes) :
  1. les nouvelles mesures sont ajoutées à l'historique   PROCESSED/temps_reel/hauteurs        (Parquet, append)
  2. l'état de chaque station est recalculé sur 30 h     PROCESSED/temps_reel/crues_stations  (Parquet + CSV)
       dernière hauteur, variation sur 6 h, maximum sur 24 h et statut :
         "montée rapide"  hausse d'au moins 50 cm en 6 h
         "en hausse"      hausse d'au moins 20 cm en 6 h
         "stable"         sinon ("en baisse" si baisse d'au moins 20 cm)
  3. résumé par commune (pour la fiche commune)          PROCESSED/temps_reel/crues_communes

Ces seuils sont un indicateur de tendance maison, PAS une vigilance officielle : la vigilance crues est publiée
par Vigicrues (https://www.vigicrues.gouv.fr). Le point de reprise (checkpoint) est dans HDFS.

Lancé par : sh scripts/run_jobs.sh temps_reel   (après le producteur producteur_hubeau.py)
"""

import sys
from pathlib import Path

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # src/ : modules communs
from commun import HDFS, MODE, PROCESSED, ecrire, session  # noqa: E402

KAFKA = "kafka:9092"
TOPIC = "hubeau_hauteurs"
HISTORIQUE = f"{PROCESSED}/temps_reel/hauteurs"
CHECKPOINT = f"{HDFS}/checkpoints/adrai_{MODE}/hubeau"
MONTEE_RAPIDE_CM, HAUSSE_CM = 50, 20

schema = T.StructType([
    T.StructField("code_station", T.StringType()),
    T.StructField("station", T.StringType()),
    T.StructField("cours_eau", T.StringType()),
    T.StructField("code_commune", T.StringType()),
    T.StructField("commune", T.StringType()),
    T.StructField("code_departement", T.StringType()),
    T.StructField("latitude", T.DoubleType()),
    T.StructField("longitude", T.DoubleType()),
    T.StructField("date_obs", T.StringType()),
    T.StructField("hauteur_mm", T.DoubleType()),
])


def etat_stations(spark):
    h = spark.read.parquet(HISTORIQUE)
    fin = h.agg(F.max("date_obs")).first()[0]
    h = h.where(F.col("date_obs") >= F.lit(fin) - F.expr("INTERVAL 30 HOURS")).dropDuplicates(["code_station", "date_obs"])
    par_station = Window.partitionBy("code_station")
    h = h.withColumn("derniere", F.max("date_obs").over(par_station))

    derniere = h.where(F.col("date_obs") == F.col("derniere"))
    # mesure de référence : la plus récente datant d'au moins 6 h avant la dernière
    il_y_a_6h = (h.where(F.col("date_obs") <= F.col("derniere") - F.expr("INTERVAL 6 HOURS"))
                 .withColumn("r", F.row_number().over(par_station.orderBy(F.desc("date_obs"))))
                 .where("r = 1").select("code_station", F.col("hauteur_mm").alias("hauteur_6h_mm")))
    max_24h = (h.where(F.col("date_obs") >= F.col("derniere") - F.expr("INTERVAL 24 HOURS"))
               .groupBy("code_station").agg(F.max("hauteur_mm").alias("hauteur_max_24h_mm"),
                                            F.count("*").alias("mesures_24h")))
    variation = F.round((F.col("hauteur_mm") - F.col("hauteur_6h_mm")) / 10, 1)
    return (derniere.join(il_y_a_6h, "code_station", "left").join(max_24h, "code_station", "left")
            .withColumn("variation_6h_cm", variation)
            .withColumn("statut", F.when(F.col("variation_6h_cm") >= MONTEE_RAPIDE_CM, "montée rapide")
                        .when(F.col("variation_6h_cm") >= HAUSSE_CM, "en hausse")
                        .when(F.col("variation_6h_cm") <= -HAUSSE_CM, "en baisse")
                        .when(F.col("variation_6h_cm").isNotNull(), "stable")
                        .otherwise("historique insuffisant"))
            .withColumn("hauteur_m", F.round(F.col("hauteur_mm") / 1000, 2))
            .withColumn("hauteur_max_24h_m", F.round(F.col("hauteur_max_24h_mm") / 1000, 2))
            .withColumn("mesure_ancienne", F.col("date_obs") < F.lit(fin) - F.expr("INTERVAL 6 HOURS"))
            .select("code_station", "station", "cours_eau", "code_commune", "commune", "code_departement",
                    "latitude", "longitude", F.col("date_obs").alias("derniere_mesure"), "hauteur_m",
                    "variation_6h_cm", "hauteur_max_24h_m", "mesures_24h", "statut", "mesure_ancienne"))


def traiter(lot, id_lot):
    if lot.isEmpty():
        return
    lot.write.mode("append").parquet(HISTORIQUE)
    spark = lot.sparkSession
    etat = etat_stations(spark).cache()
    ecrire(etat.orderBy("code_departement", "code_station"), "temps_reel/crues_stations")
    rang = F.when(F.col("statut") == "montée rapide", 3).when(F.col("statut") == "en hausse", 2).otherwise(1)
    communes = (etat.groupBy("code_commune", "commune", "code_departement").agg(
        F.count("*").alias("stations"),
        F.sum((F.col("statut") == "montée rapide").cast("int")).alias("stations_montee_rapide"),
        F.sum((F.col("statut") == "en hausse").cast("int")).alias("stations_en_hausse"),
        F.max(rang).alias("rang"), F.max("derniere_mesure").alias("derniere_mesure"))
        .withColumn("statut", F.when(F.col("rang") == 3, "montée rapide").when(F.col("rang") == 2, "en hausse")
                    .otherwise("normal")).drop("rang"))
    ecrire(communes, "temps_reel/crues_communes")
    etat.unpersist()
    print(f"[crues] lot {id_lot} : {lot.count()} mesures", flush=True)


spark = session("crues-temps-reel")
mesures = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA)
           .option("subscribe", TOPIC)
           .option("startingOffsets", "earliest")
           .option("failOnDataLoss", "false")
           .load()
           .select(F.from_json(F.col("value").cast("string"), schema).alias("m"))
           .select("m.*")
           .withColumn("date_obs", F.to_timestamp("date_obs"))
           .where(F.col("code_station").isNotNull() & F.col("date_obs").isNotNull()))

(mesures.writeStream.foreachBatch(traiter)
 .option("checkpointLocation", CHECKPOINT)
 .trigger(processingTime="2 minutes")
 .start()
 .awaitTermination())
