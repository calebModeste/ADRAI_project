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
# DVF+ open-data (Cerema) : une ligne par vente, depuis 2014, géolocalisée (Lambert 93), une archive par région.
# https://www.data.gouv.fr/datasets/dvf-open-data -> https://cerema.app.box.com/v/dvfplus-opendata
# Édition octobre 2026 (ED261), format CSV. Les identifiants Box changent à chaque édition : les mettre à jour ici.
#   R011 = Île-de-France (Paris), R053 = Bretagne (Rennes), R076 = Occitanie (Toulouse, Montpellier)
DVFPLUS_URL="https://cerema.app.box.com/index.php?rm=box_download_shared_file&vanity_name=dvfplus-opendata&file_id="
DVFPLUS_FILES=${DVFPLUS_FILES:-"R011:f_2594554173489 R053:f_2594555958583 R076:f_2594559155087"}
# Contours des communes et arrondissements du périmètre (API Géo, IGN Admin Express), pour la carte du dashboard
GEO_API="https://geo.api.gouv.fr/communes"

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

hdfs_taille() {  # taille d'un fichier HDFS en octets (vide s'il n'existe pas)
    curl -fs "$NAMENODE_HTTP/webhdfs/v1$1?op=GETFILESTATUS&user.name=$HDFS_USER" \
        | grep -oE '"length":[0-9]+' | cut -d: -f2
}

hdfs_put() {  # hdfs_put <fichier local> <chemin HDFS>
    if [ "$FORCE" != "1" ] && [ "$(hdfs_taille "$2")" = "$(wc -c < "$1" | tr -d ' ')" ]; then
        log "déjà dans HDFS : $2"
        return
    fi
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
for item in $DVFPLUS_FILES; do
    region=${item%%:*}
    zip="$DATA_DIR/dvfplus/DVF_PLUS_CSV_$region.zip"
    dir="$DATA_DIR/dvfplus/$region"
    download "$DVFPLUS_URL${item#*:}" "$zip"
    # Spark ne lit pas le zip : on en extrait les CSV (un par région, ou un par département pour
    # les grandes régions). L'archive d'origine est gardée telle quelle.
    if [ ! -f "$dir/.extrait" ] || [ "$FORCE" = "1" ]; then
        rm -rf "$dir" && mkdir -p "$dir"
        log "extraction : $zip"
        unzip -o -q -j "$zip" '1_DONNEES_LIVRAISON/*.csv' -d "$dir"
        touch "$dir/.extrait"
    fi
done
# un GeoJSON par code INSEE de data/ref/villes.csv
for code in $(tail -n +2 "$REF_DIR/villes.csv" | cut -d, -f1); do
    download "$GEO_API/$code?fields=nom,code&format=geojson&geometry=contour" "$DATA_DIR/contours/$code.geojson"
done

# 2. Copie dans HDFS --------------------------------------------------------
wait_hdfs
for y in $DVF_YEARS; do
    hdfs_put "$DATA_DIR/dvf/$y/full.csv.gz" "/data/raw/dvf/$y/full.csv.gz"
done
hdfs_put "$DATA_DIR/terralyse/prix-immobilier-communes-series-2014-2025.csv" \
         "/data/raw/terralyse/prix-immobilier-communes-series-2014-2025.csv"
hdfs_put "$DATA_DIR/stats_dvf/stats_dvf.csv" "/data/raw/stats_dvf/stats_dvf.csv"
for item in $DVFPLUS_FILES; do
    region=${item%%:*}
    hdfs_put "$DATA_DIR/dvfplus/DVF_PLUS_CSV_$region.zip" "/data/raw/dvfplus/DVF_PLUS_CSV_$region.zip"
    for f in "$DATA_DIR/dvfplus/$region"/*.csv; do
        hdfs_put "$f" "/data/staging/dvfplus/region=$region/$(basename "$f")"
    done
done
for f in "$DATA_DIR/contours"/*.geojson; do
    hdfs_put "$f" "/data/raw/contours/$(basename "$f")"
done
# Tables de référence : même arborescence que data/ref/ du dépôt (villes.csv, assurance/*.csv)
for f in "$REF_DIR"/*.csv "$REF_DIR"/*/*.csv; do
    [ -f "$f" ] || continue
    hdfs_put "$f" "/data/ref/${f#"$REF_DIR"/}"
done

log "terminé"
