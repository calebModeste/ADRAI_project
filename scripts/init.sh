#!/bin/sh
# Récupération des données ADRAI.
# Exécuté par le conteneur "init" (docker compose up) :
#   1. télécharge les fichiers bruts, tels quels, dans le volume DATA_DIR ;
#   2. les copie dans HDFS (via WebHDFS) sous /data/raw, avec les tables de référence sous /data/ref.
# Relançable : un fichier déjà téléchargé n'est pas retéléchargé (FORCE=1 pour forcer).
set -eu

DATA_DIR=${DATA_DIR:-/data/raw}
REF_DIR=${REF_DIR:-/ref}
NAMENODE_HTTP=${NAMENODE_HTTP:-http://namenode:9870}
HDFS_USER=${HDFS_USER:-root}
DVF_YEARS=${DVF_YEARS:-"2021 2022 2023 2024 2025"}
FORCE=${FORCE:-0}

DVF_BASE="https://files.data.gouv.fr/geo-dvf/latest/csv"
TERRALYSE_URL="https://static.data.gouv.fr/resources/prix-immobilier-par-commune-ventes-2014-a-2025-dvf-millesime-2026/20261026-112727/prix-immobilier-communes-series-2014-2025.csv"
# Statistiques DVF (Etalab) : nb de ventes, moyenne et médiane €/m² par mois, du national à la section cadastrale
# https://www.data.gouv.fr/datasets/statistiques-dvf
STATS_DVF_URL="https://data-pipeline-open.s3.sbg.io.cloud.ovh.net/dvf/stats_dvf.csv"

log() { echo "[init] $*"; }

download() {  # download <url> <fichier>
    if [ -s "$2" ] && [ "$FORCE" != "1" ]; then
        log "déjà présent : $2"
        return
    fi
    mkdir -p "$(dirname "$2")"
    log "téléchargement : $1"
    curl -fL --retry 3 --retry-delay 5 -o "$2.part" "$1"
    mv "$2.part" "$2"
}

wait_hdfs() {  # attend que le namenode réponde et qu'au moins un datanode soit vivant
    log "attente de HDFS..."
    i=0
    until curl -fs "$NAMENODE_HTTP/jmx?qry=Hadoop:service=NameNode,name=FSNamesystemState" \
          | grep -Eq '"NumLiveDataNodes" : [1-9]'; do
        i=$((i + 1))
        [ "$i" -gt 60 ] && { log "HDFS indisponible"; exit 1; }
        sleep 5
    done
    until curl -fs "$NAMENODE_HTTP/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo" \
          | grep -q '"Safemode" : ""'; do
        sleep 5
    done
    log "HDFS prêt"
}

hdfs_put() {  # hdfs_put <fichier local> <chemin HDFS>
    curl -fsS -X PUT "$NAMENODE_HTTP/webhdfs/v1$(dirname "$2")?op=MKDIRS&user.name=$HDFS_USER" >/dev/null
    # WebHDFS : le namenode répond par une redirection vers le datanode qui reçoit les octets
    location=$(curl -fsS -X PUT -o /dev/null -w '%{redirect_url}' \
        "$NAMENODE_HTTP/webhdfs/v1$2?op=CREATE&overwrite=true&user.name=$HDFS_USER")
    curl -fsS -X PUT -T "$1" "$location" >/dev/null
    log "HDFS <- $2"
}

# 1. Téléchargement dans le volume ----------------------------------------
for y in $DVF_YEARS; do
    download "$DVF_BASE/$y/full.csv.gz" "$DATA_DIR/dvf/$y/full.csv.gz"
done
download "$TERRALYSE_URL" "$DATA_DIR/terralyse/prix-immobilier-communes-series-2014-2025.csv"
download "$STATS_DVF_URL" "$DATA_DIR/stats_dvf/stats_dvf.csv"

# 2. Copie dans HDFS --------------------------------------------------------
wait_hdfs
for y in $DVF_YEARS; do
    hdfs_put "$DATA_DIR/dvf/$y/full.csv.gz" "/data/raw/dvf/$y/full.csv.gz"
done
hdfs_put "$DATA_DIR/terralyse/prix-immobilier-communes-series-2014-2025.csv" \
         "/data/raw/terralyse/prix-immobilier-communes-series-2014-2025.csv"
hdfs_put "$DATA_DIR/stats_dvf/stats_dvf.csv" "/data/raw/stats_dvf/stats_dvf.csv"
for f in "$REF_DIR"/*.csv; do
    hdfs_put "$f" "/data/ref/$(basename "$f")"
done

log "terminé"
