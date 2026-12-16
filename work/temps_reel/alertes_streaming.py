import sys

from pyspark.sql import functions as F
from pyspark.sql import types as T

sys.path.append("/home/jovyan/work")
from config import CHECKPOINTS, HDFS, KAFKA, SEUIL_GEL, SEUIL_RAFALE, SEUILS_CANICULE, TEMPS_REEL, session

spark = session("alertes-temps-reel", coeurs=2)

schema = T.StructType([
    T.StructField("ville", T.StringType()),
    T.StructField("station", T.StringType()),
    T.StructField("heure", T.StringType()),
    T.StructField("temp", T.DoubleType()),
    T.StructField("point_rosee", T.DoubleType()),
    T.StructField("vent_kt", T.DoubleType()),
    T.StructField("rafale_kt", T.DoubleType()),
    T.StructField("direction", T.IntegerType()),
    T.StructField("pression", T.DoubleType()),
    T.StructField("temps", T.StringType()),
    T.StructField("brut", T.StringType()),
])

obs = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", KAFKA)
       .option("subscribe", "metar")
       .option("startingOffsets", "earliest")
       .load()
       .select(F.from_json(F.col("value").cast("string"), schema).alias("m"))
       .select("m.*")
       .withColumn("heure", F.to_timestamp("heure"))
       .withColumn("vent", F.round(F.col("vent_kt") * 1.852, 0))       # noeuds -> km/h
       .withColumn("rafale", F.round(F.col("rafale_kt") * 1.852, 0))
       .withColumn("temps", F.coalesce("temps", F.lit("")))
       .withColumn("date", F.to_date("heure")))

seuil_chaleur = F.coalesce(*[F.when(F.col("ville") == v, F.lit(float(t))) for v, (t, _) in SEUILS_CANICULE.items()])
vent_max = F.greatest(F.coalesce("rafale", F.lit(0)), F.coalesce("vent", F.lit(0)))
wx = F.col("temps")

# (type, condition, niveau)
regles = [
    ("forte_chaleur", F.col("temp") >= seuil_chaleur, "orange"),
    ("chaleur", (F.col("temp") >= 30) & (F.col("temp") < seuil_chaleur), "jaune"),
    ("grand_froid", F.col("temp") <= SEUIL_GEL, "orange"),
    ("tempete", vent_max >= SEUIL_RAFALE, "orange"),
    ("vent_fort", (vent_max >= 60) & (vent_max < SEUIL_RAFALE), "jaune"),
    ("orage", wx.contains("TS"), "jaune"),
    ("grele", wx.rlike("GR|GS"), "orange"),
    ("fortes_pluies", wx.rlike(r"\+[A-Z]*RA"), "jaune"),
    ("neige", wx.contains("SN"), "jaune"),
    ("brouillard", wx.contains("FG"), "jaune"),
]

alertes = (obs
           .select("ville", "station", "heure", "temp", "vent", "rafale", "temps", "brut",
                   F.explode(F.array(*[
                       F.when(cond, F.struct(F.lit(t).alias("type"), F.lit(n).alias("niveau")))
                       for t, cond, n in regles])).alias("a"))
           .filter(F.col("a").isNotNull())
           .select("ville", "station", "heure", "a.type", "a.niveau", "temp", "vent", "rafale", "temps", "brut"))

# 1) toutes les observations dans HDFS
q1 = (obs.drop("vent_kt", "rafale_kt")
      .writeStream.format("parquet")
      .option("path", f"{HDFS}{TEMPS_REEL}/observations")
      .option("checkpointLocation", f"{CHECKPOINTS}/observations")
      .partitionBy("date")
      .trigger(processingTime="1 minute")
      .start())


# 2) les alertes dans kafka et dans HDFS
def publier(batch, numero):
    if batch.isEmpty():
        return
    batch.persist()
    (batch.select(F.col("ville").alias("key"),
                  F.to_json(F.struct(*[F.col(c) for c in batch.columns])).alias("value"))
     .write.format("kafka")
     .option("kafka.bootstrap.servers", KAFKA)
     .option("topic", "alertes")
     .save())
    batch.withColumn("date", F.to_date("heure")).write.mode("append").partitionBy("date") \
        .json(f"{HDFS}{TEMPS_REEL}/alertes")
    for a in batch.collect():
        print(f"ALERTE {a['niveau']:6} {a['ville']:12} {a['type']:14} {a['heure']}  {a['brut']}", flush=True)
    batch.unpersist()


q2 = (alertes.writeStream
      .foreachBatch(publier)
      .option("checkpointLocation", f"{CHECKPOINTS}/alertes")
      .trigger(processingTime="1 minute")
      .start())

print("metar -> alertes en cours (ctrl+c pour arreter)", flush=True)
spark.streams.awaitAnyTermination()
