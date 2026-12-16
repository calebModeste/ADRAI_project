from functools import reduce

from pyspark.sql import Window
from pyspark.sql import functions as F

from config import (HDFS, JOURS_SECS, PROPRE, RESULTATS, SEUIL_GEL, SEUIL_PLUIE, SEUIL_RAFALE,
                    SEUILS_CANICULE, session)

spark = session("evenements")

jours = spark.read.parquet(f"{HDFS}{PROPRE}/journalier")

seuils = spark.createDataFrame([(v, float(a), float(b)) for v, (a, b) in SEUILS_CANICULE.items()],
                               ["ville", "seuil_tmax", "seuil_tmin"])
jours = jours.join(F.broadcast(seuils), "ville")

# canicule comme Meteo-France : moyenne sur 3 jours des tmax et des tmin au-dessus des seuils
trois_jours = Window.partitionBy("ville").orderBy("date").rowsBetween(-2, 0)
jours = (jours.withColumn("ibm_max", F.avg("tmax").over(trois_jours))
         .withColumn("ibm_min", F.avg("tmin").over(trois_jours)))

regles = {
    "canicule":     (F.col("ibm_max") >= F.col("seuil_tmax")) & (F.col("ibm_min") >= F.col("seuil_tmin")),
    "fortes_pluies": F.col("pluie") >= SEUIL_PLUIE,
    "tempete":       F.col("rafale") >= SEUIL_RAFALE,
    "grand_froid":   F.col("tmin") <= SEUIL_GEL,
    "orage":         F.col("orage") == 1,
    "grele":         F.col("grele") == 1,
    "neige":        (F.col("neige") == 1) | (F.col("neige_sol") > 0),
    "secheresse":    F.col("pluie") < 1,
}
valeurs = {
    "canicule": "tmax", "fortes_pluies": "pluie", "tempete": "rafale", "grand_froid": "tmin",
    "orage": "pluie", "grele": "pluie", "neige": "tmin", "secheresse": "tmax",
}
duree_min = {"secheresse": JOURS_SECS}

# une ligne par jour et par phenomene
extremes = reduce(lambda a, b: a.unionByName(b), [
    jours.filter(cond).select("ville", "date", F.lit(t).alias("type"), F.col(valeurs[t]).alias("valeur"))
    for t, cond in regles.items()
])

# jours qui se suivent = meme episode
w = Window.partitionBy("ville", "type").orderBy("date")
episodes = (extremes
            .withColumn("groupe", F.date_sub("date", F.row_number().over(w)))
            .groupBy("ville", "type", "groupe")
            .agg(F.min("date").alias("debut"), F.max("date").alias("fin"), F.count("*").alias("duree"),
                 F.max("valeur").alias("v_max"), F.min("valeur").alias("v_min"),
                 F.round(F.sum("valeur"), 1).alias("cumul"))
            .withColumn("intensite", F.when(F.col("type") == "grand_froid", F.col("v_min")).otherwise(F.col("v_max")))
            .drop("groupe", "v_max", "v_min"))

mini = F.coalesce(*[F.when(F.col("type") == t, F.lit(d)) for t, d in duree_min.items()], F.lit(1))
episodes = (episodes.filter(F.col("duree") >= mini)
            .withColumn("annee", F.year("debut"))
            .withColumn("mois", F.month("debut")))

# les jours de secheresse ou de canicule qui ne font pas un vrai episode ne comptent pas
vrais_jours = (extremes.alias("j")
               .join(episodes.alias("e"),
                     (F.col("j.ville") == F.col("e.ville")) & (F.col("j.type") == F.col("e.type"))
                     & F.col("j.date").between(F.col("e.debut"), F.col("e.fin")))
               .select("j.*")
               .withColumn("annee", F.year("date")).withColumn("mois", F.month("date")))

episodes.write.mode("overwrite").parquet(f"{HDFS}{RESULTATS}/episodes")
vrais_jours.write.mode("overwrite").parquet(f"{HDFS}{RESULTATS}/jours_extremes")

episodes = spark.read.parquet(f"{HDFS}{RESULTATS}/episodes")
print("episodes par ville et par type")
episodes.groupBy("type").pivot("ville").count().na.fill(0).orderBy("type").show()

print("episodes les plus longs / les plus forts")
for t in ["canicule", "fortes_pluies", "tempete", "grand_froid", "secheresse"]:
    tri = F.col("intensite").asc() if t == "grand_froid" else F.col("intensite").desc()
    if t in ("canicule", "secheresse"):
        tri = F.col("duree").desc()
    episodes.filter(F.col("type") == t).orderBy(tri).limit(5).show(truncate=False)

spark.stop()
