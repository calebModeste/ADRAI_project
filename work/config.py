from hdfs import InsecureClient

MASTER = "spark://spark-master:7077"
HDFS = "hdfs://namenode:9000"
WEBHDFS = "http://namenode:9870"
KAFKA = "kafka:9092"
CHECKPOINTS = "/home/jovyan/work/checkpoints"

ANNEES = range(2021, 2026)

# une station NOAA par ville (meme station pour toutes les sources)
# ghcn = GHCN-Daily, isd = USAF de la station (GSOD et ISD-Lite), metar = code OACI
VILLES = {
    "Paris":       {"ghcn": "FRM00007149", "isd": "071490", "metar": "LFPO", "station": "Orly", "lat": 48.717, "lon": 2.384},
    "Toulouse":    {"ghcn": "FR000007630", "isd": "076300", "metar": "LFBO", "station": "Blagnac", "lat": 43.621, "lon": 1.379},
    "Rennes":      {"ghcn": "FR000007130", "isd": "071300", "metar": "LFRN", "station": "Saint-Jacques", "lat": 48.069, "lon": -1.734},
    "Montpellier": {"ghcn": "FRE00106207", "isd": "076430", "metar": "LFMT", "station": "Fréjorgues", "lat": 43.577, "lon": 3.963},
}

# seuils canicule de Meteo-France pour chaque departement (tmax, tmin)
SEUILS_CANICULE = {
    "Paris": (31, 21),
    "Toulouse": (36, 21),
    "Rennes": (34, 20),
    "Montpellier": (35, 22),
}

SEUIL_PLUIE = 40        # mm en une journee
SEUIL_RAFALE = 90       # km/h
SEUIL_GEL = -5          # degres (tmin)
JOURS_SECS = 25         # jours de suite sans pluie (< 1 mm)

# dossiers dans HDFS
BRUT = "/noaa/brut"
PROPRE = "/noaa/propre"
RESULTATS = "/noaa/resultats"
GRAPHES = "/noaa/graphes"
TEMPS_REEL = "/noaa/temps_reel"


def hdfs():
    return InsecureClient(WEBHDFS, user="root")


def session(nom, coeurs=4):
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder
             .appName(nom)
             .master(MASTER)
             .config("spark.cores.max", coeurs)
             .config("spark.executor.memory", "1g")
             .config("spark.sql.shuffle.partitions", "8")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark
