from pyspark.sql import Window
from pyspark.sql import functions as F

from config import HDFS, PROPRE, RESULTATS, SEUILS_CANICULE, session

spark = session("agregats")

jours = spark.read.parquet(f"{HDFS}{PROPRE}/journalier")
horaire = spark.read.parquet(f"{HDFS}{PROPRE}/horaire")
episodes = spark.read.parquet(f"{HDFS}{RESULTATS}/episodes")
extremes = spark.read.parquet(f"{HDFS}{RESULTATS}/jours_extremes")


def sauver(df, nom):
    # json pour le dashboard + csv
    df = df.coalesce(1)
    df.write.mode("overwrite").json(f"{HDFS}{RESULTATS}/dashboard/{nom}")
    df.write.mode("overwrite").option("header", True).csv(f"{HDFS}{RESULTATS}/csv/{nom}")
    print(f"--- {nom}")
    df.show(12, truncate=False)


# Q1 : quelle ville est la plus touchee, et par quoi ?
bilan = (episodes.groupBy("ville", "type")
         .agg(F.count("*").alias("episodes"), F.sum("duree").alias("jours"),
              F.max("duree").alias("plus_long")))
sauver(bilan.orderBy("ville", "type"), "bilan")

# Q2 : est-ce que ca augmente d'une annee a l'autre ?
par_annee = extremes.groupBy("ville", "annee", "type").agg(F.count("*").alias("jours"))
sauver(par_annee.orderBy("ville", "annee", "type"), "par_annee")

# Q3 : a quelle saison arrive chaque phenomene ?
par_mois = extremes.groupBy("ville", "mois", "type").agg(F.count("*").alias("jours"))
sauver(par_mois.orderBy("ville", "mois", "type"), "par_mois")

# Q4 : les episodes les plus marquants
# le froid se classe par la plus basse temperature, la secheresse par la duree
critere = (F.when(F.col("type") == "grand_froid", F.col("intensite"))
           .when(F.col("type") == "secheresse", -F.col("duree"))
           .otherwise(-F.col("intensite")))
rang = Window.partitionBy("type").orderBy(critere, F.col("duree").desc())
top = (episodes.filter(F.col("type").isin("canicule", "fortes_pluies", "tempete", "grand_froid", "secheresse"))
       .withColumn("rang", F.row_number().over(rang))
       .filter("rang <= 10")
       .select("type", "rang", "ville", F.col("debut").cast("string"), F.col("fin").cast("string"),
               "duree", "intensite", "cumul"))
sauver(top.orderBy("type", "rang"), "top_episodes")

# Q5 : chaleur et pluie annee par annee
seuils = spark.createDataFrame([(v, float(a)) for v, (a, _) in SEUILS_CANICULE.items()], ["ville", "seuil"])
climat = (jours.join(seuils, "ville")
          .groupBy("ville", "annee")
          .agg(F.round(F.avg("tmax"), 1).alias("tmax_moy"),
               F.max("tmax").alias("tmax_record"),
               F.min("tmin").alias("tmin_record"),
               F.sum(F.when(F.col("tmax") >= 30, 1).otherwise(0)).alias("jours_30"),
               F.sum(F.when(F.col("tmax") >= 35, 1).otherwise(0)).alias("jours_35"),
               F.sum(F.when(F.col("tmin") >= 20, 1).otherwise(0)).alias("nuits_tropicales"),
               F.sum(F.when(F.col("tmin") <= 0, 1).otherwise(0)).alias("jours_gel"),
               F.round(F.sum("pluie"), 0).alias("pluie_totale"),
               F.sum(F.when(F.col("pluie") >= 1, 1).otherwise(0)).alias("jours_pluie"),
               F.max("pluie").alias("pluie_max_jour"),
               F.max("rafale").alias("rafale_max")))
moyenne = Window.partitionBy("ville")
climat = climat.withColumn("ecart_pluie_pct", F.round(
    (F.col("pluie_totale") / F.avg("pluie_totale").over(moyenne) - 1) * 100, 0))
sauver(climat.orderBy("ville", "annee"), "climat_annuel")

# Q6 : donnees horaires (heures de forte chaleur, pluie la plus forte en 1h)
heures = (horaire.groupBy("ville", "annee")
          .agg(F.sum(F.when(F.col("temp") >= 35, 1).otherwise(0)).alias("heures_35"),
               F.sum(F.when(F.col("temp") >= 30, 1).otherwise(0)).alias("heures_30"),
               F.max("temp").alias("temp_max_horaire"),
               F.max("pluie_1h").alias("pluie_max_1h"),
               F.max("vent").alias("vent_max_horaire"),
               F.count("*").alias("heures_mesurees")))
sauver(heures.orderBy("ville", "annee"), "horaire")

# Q7 : jours avec au moins un phenomene dangereux (hors secheresse)
risque = (extremes.filter(F.col("type") != "secheresse")
          .select("ville", "annee", "date").distinct()
          .groupBy("ville", "annee").agg(F.count("*").alias("jours_risque")))
sauver(risque.orderBy("ville", "annee"), "jours_risque")

# jours de canicule (points sur la courbe du dashboard)
sauver(extremes.filter(F.col("type") == "canicule").select("ville", F.col("date").cast("string")).orderBy("ville", "date"),
       "jours_canicule")

# serie jour par jour pour les courbes du dashboard
serie = jours.select("ville", F.col("date").cast("string"), "tmax", "tmin", "pluie", "rafale")
sauver(serie.orderBy("ville", "date"), "serie")

spark.stop()
