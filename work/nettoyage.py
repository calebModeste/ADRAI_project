from pyspark.sql import functions as F

from config import BRUT, HDFS, PROPRE, VILLES, session

spark = session("nettoyage")

stations = spark.createDataFrame(
    [(v, s["ghcn"], s["isd"]) for v, s in VILLES.items()], ["ville", "ghcn", "isd"])


def nombre(col, manquant=None):
    c = F.trim(F.col(col)).cast("double")
    return F.when(c == manquant, None).otherwise(c) if manquant is not None else c


# --- GHCN-Daily : temperatures et pluie (en dixiemes)
ghcn = (spark.read.option("header", True).csv(f"{HDFS}{BRUT}/ghcn/*.csv")
        .withColumn("date", F.to_date("DATE"))
        .filter(F.year("date").between(2021, 2025))
        .join(stations, F.col("STATION") == F.col("ghcn"))
        .select("ville", "date",
                (nombre("TMAX") / 10).alias("tmax"),
                (nombre("TMIN") / 10).alias("tmin"),
                (nombre("TAVG") / 10).alias("tmoy"),
                (nombre("PRCP") / 10).alias("pluie"),
                nombre("SNWD").alias("neige_sol")))

# --- GSOD : vent, rafales et phenomenes observes (FRSHTT)
gsod = (spark.read.option("header", True).csv(f"{HDFS}{BRUT}/gsod/*/*.csv")
        .withColumn("isd", F.substring("STATION", 1, 6))
        .join(stations.select("ville", "isd"), "isd")
        .withColumn("f", F.lpad(F.trim("FRSHTT"), 6, "0"))
        .select("ville", F.to_date("DATE").alias("date"),
                F.round(nombre("GUST", 999.9) * 1.852, 1).alias("rafale"),      # noeuds -> km/h
                F.round(nombre("MXSPD", 999.9) * 1.852, 1).alias("vent_max"),
                F.round(nombre("VISIB", 999.9) * 1.609, 1).alias("visibilite"),  # miles -> km
                *[F.substring("f", i + 1, 1).cast("int").alias(nom) for i, nom in
                  enumerate(["brouillard", "pluie_obs", "neige", "grele", "orage", "tornade"])]))

journalier = (ghcn.join(gsod, ["ville", "date"], "left")
              .withColumn("annee", F.year("date"))
              .withColumn("mois", F.month("date")))

journalier.write.mode("overwrite").partitionBy("annee").parquet(f"{HDFS}{PROPRE}/journalier")
print("journalier :", journalier.count(), "lignes")
journalier.groupBy("ville").agg(F.count("*").alias("jours"),
                                F.count("tmax").alias("avec_tmax"),
                                F.count("pluie").alias("avec_pluie"),
                                F.count("rafale").alias("avec_rafale"),
                                F.min("date"), F.max("date")).show()

# --- ISD-Lite : donnees horaires (fichiers .gz lus directement par spark)
morceaux = F.split(F.trim("value"), r"\s+")


def champ(i, diviseur=1):
    c = morceaux.getItem(i).cast("int")
    return F.when(c == -9999, None).otherwise(c / diviseur)


horaire = (spark.read.text(f"{HDFS}{BRUT}/isd_lite/*/*.gz")
           .withColumn("isd", F.regexp_extract(F.input_file_name(), r"(\d{6})-99999-\d{4}\.gz", 1))
           .join(F.broadcast(stations.select("ville", "isd")), "isd")
           .select("ville",
                   F.make_timestamp(morceaux[0].cast("int"), morceaux[1].cast("int"), morceaux[2].cast("int"),
                                    morceaux[3].cast("int"), F.lit(0), F.lit(0)).alias("heure"),
                   champ(4, 10).alias("temp"),
                   F.round(champ(8, 10) * 3.6, 1).alias("vent"),           # m/s -> km/h
                   # -1 = traces de pluie
                   F.when(champ(10) == -1, 0.0).otherwise(champ(10, 10)).alias("pluie_1h"))
           .withColumn("annee", F.year("heure")))

horaire.write.mode("overwrite").partitionBy("annee").parquet(f"{HDFS}{PROPRE}/horaire")
print("horaire :", horaire.count(), "lignes")
horaire.groupBy("ville").agg(F.count("*").alias("heures"), F.min("heure"), F.max("heure"),
                             F.max("temp"), F.max("vent")).show()

spark.stop()
