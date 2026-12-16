import requests

from config import ANNEES, BRUT, VILLES, hdfs

# les fichiers vont direct de la NOAA vers HDFS, rien n'est garde sur le PC
GHCN = "https://www.ncei.noaa.gov/data/global-historical-climatology-network-daily/access/{}.csv"
GSOD = "https://www.ncei.noaa.gov/data/global-summary-of-the-day/access/{}/{}99999.csv"
ISD_LITE = "https://noaa-isd-pds.s3.amazonaws.com/isd-lite/data/{0}/{1}-99999-{0}.gz"
DOC = "https://noaa-isd-pds.s3.amazonaws.com/isd-lite/isd-lite-format.pdf"

client = hdfs()
total = 0


def envoyer(url, chemin):
    global total
    if client.status(chemin, strict=False) is not None:
        print("deja la :", chemin)
        return
    rep = requests.get(url, timeout=120)
    if rep.status_code != 200:
        print("pas trouve :", url, rep.status_code)
        return
    client.write(chemin, rep.content, overwrite=True)
    total += len(rep.content)
    print(f"{len(rep.content) / 1024:8.0f} Ko  {chemin}")


for ville, s in VILLES.items():
    print(f"--- {ville} ({s['station']})")
    # ghcn : un seul fichier avec tout l'historique de la station
    envoyer(GHCN.format(s["ghcn"]), f"{BRUT}/ghcn/{s['ghcn']}.csv")
    for annee in ANNEES:
        envoyer(GSOD.format(annee, s["isd"]), f"{BRUT}/gsod/{annee}/{s['isd']}99999.csv")
        envoyer(ISD_LITE.format(annee, s["isd"]), f"{BRUT}/isd_lite/{annee}/{s['isd']}-99999-{annee}.gz")

envoyer(DOC, f"{BRUT}/doc/isd-lite-format.pdf")
print(f"total envoye dans HDFS : {total / 1024 / 1024:.1f} Mo")
