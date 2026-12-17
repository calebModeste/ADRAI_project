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
# test : régions DVF+ des 4 villes de l'étude ; prod : toute la France (voir .env à la racine)
ADRAI_MODE=${ADRAI_MODE:-test}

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
#   Liste complète (prod) : 13 régions de métropole + 4 DOM (Mayotte n'est pas dans DVF).
#   Les régions du mode test doivent rester celles de REGIONS_DVFPLUS_TEST dans src/commun.py.
DVFPLUS_FILES_TEST="R011:f_2594554173489 R053:f_2594555958583 R076:f_2594559155087"
DVFPLUS_FILES_PROD="R011:f_2594554173489 R024:f_2594551777700 R027:f_2594556073757 R028:f_2594556848847
R032:f_2594552941588 R044:f_2594553632470 R052:f_2594554339071 R053:f_2594555958583 R075:f_2594545079047
R076:f_2594559155087 R084:f_2594556515946 R093:f_2594557671836 R094:f_2594554650688
R001:f_2594539667862 R002:f_2594550688705 R003:f_2594552620615 R004:f_2594550231690"
case "$ADRAI_MODE" in
    test) DVFPLUS_FILES=${DVFPLUS_FILES:-$DVFPLUS_FILES_TEST} ;;
    prod) DVFPLUS_FILES=${DVFPLUS_FILES:-$DVFPLUS_FILES_PROD} ;;
    *) echo "[init] ADRAI_MODE doit valoir test ou prod (reçu : $ADRAI_MODE)"; exit 1 ;;
esac
# Contours des communes (arrondissements de Paris, Lyon, Marseille compris) et des départements,
# IGN Admin Express simplifié à 100 m (Etalab) : carte du dashboard et référentiel des communes en prod
CONTOURS_BASE="https://etalab-datasets.geo.data.gouv.fr/contours-administratifs/2025/geojson"
CONTOURS_FILES="communes-100m.geojson.gz departements-100m.geojson.gz"

# --- Données "où acheter" : coût de détention, loyers, dynamique, risques --------------------------------
# Départements des données lourdes (DPE, argiles) : en test ceux des 4 villes, en prod toute la France.
DEPARTEMENTS_TEST="31 34 35 75"
# En prod, les départements des 8 plus grandes villes d'abord (accueil du tableau de bord), puis les autres.
DEPARTEMENTS_PRIORITAIRES="75 13 69 31 06 44 34 67"
DEPARTEMENTS_PROD="$DEPARTEMENTS_PRIORITAIRES $(for d in $(seq -w 1 19) 2A 2B $(seq 21 95) 971 972 973 974 976; do
    case " $DEPARTEMENTS_PRIORITAIRES " in *" $d "*) ;; *) printf '%s ' "$d" ;; esac; done)"
# LIMITE_MINUTES (facultatif) : au-delà de N minutes depuis le début de l'init, on ne télécharge plus de nouveau
# département (DPE, argiles). Les départements déjà téléchargés vont dans HDFS ; relancer l'init complète le reste.
LIMITE_MINUTES=${LIMITE_MINUTES:-}
DEBUT_INIT=$(date +%s)
case "$ADRAI_MODE" in
    test) DEPARTEMENTS=${DEPARTEMENTS:-$DEPARTEMENTS_TEST} ;;
    prod) DEPARTEMENTS=${DEPARTEMENTS:-$DEPARTEMENTS_PROD} ;;
esac
# DPE des logements existants depuis juillet 2021 (ADEME, ~16 millions de diagnostics, API data-fair paginée).
# https://www.data.gouv.fr/datasets/dpe-logements-existants-depuis-juillet-2021/
DPE_API="https://data.ademe.fr/data-fair/api/v1/datasets/dpe03existant/lines"
DPE_COLONNES="numero_dpe,date_etablissement_dpe,etiquette_dpe,etiquette_ges,type_batiment,periode_construction,surface_habitable_logement,conso_5_usages_par_m2_ep,cout_total_5_usages,code_insee_ban,code_departement_ban,coordonnee_cartographique_x_ban,coordonnee_cartographique_y_ban"
# Taux de taxe foncière votés, 2021-2025, par commune (DGFiP, fiscalité locale des particuliers)
# https://www.data.gouv.fr/datasets/fiscalite-locale-des-particuliers
FISCALITE_URL="https://data.economie.gouv.fr/api/explore/v2.1/catalog/datasets/fiscalite-locale-des-particuliers/exports/csv?select=exercice,insee_com,libcom,dep,taux_global_tfb,taux_global_tfnb,taux_plein_teom&delimiter=%3B"
# Carte des loyers (ANIL / ministère du Logement), loyer d'annonce €/m² charges comprises, par commune
# https://www.data.gouv.fr/datasets/carte-des-loyers-indicateurs-de-loyers-dannonce-par-commune-en-2025
LOYERS_FILES="2022:appartement:https://static.data.gouv.fr/resources/carte-des-loyers-indicateurs-de-loyers-dannonce-par-commune-en-2022/20221216-153948/pred-app-mef-dhup.csv
2022:maison:https://static.data.gouv.fr/resources/carte-des-loyers-indicateurs-de-loyers-dannonce-par-commune-en-2022/20221216-154025/pred-mai-mef-dhup.csv
2023:appartement:https://static.data.gouv.fr/resources/carte-des-loyers-indicateurs-de-loyers-dannonce-par-commune-en-2023/20240115-134743/pred-app-mef-dhup.csv
2023:maison:https://static.data.gouv.fr/resources/carte-des-loyers-indicateurs-de-loyers-dannonce-par-commune-en-2023/20240115-134640/pred-mai-mef-dhup.csv
2024:appartement:https://static.data.gouv.fr/resources/carte-des-loyers-indicateurs-de-loyers-dannonce-par-commune-en-2024/20241205-153050/pred-app-mef-dhup.csv
2024:maison:https://static.data.gouv.fr/resources/carte-des-loyers-indicateurs-de-loyers-dannonce-par-commune-en-2024/20241205-145700/pred-mai-mef-dhup.csv
2025:appartement:https://static.data.gouv.fr/resources/carte-des-loyers-indicateurs-de-loyers-dannonce-par-commune-en-2025/20251211-145010/pred-app-mef-dhup.csv
2025:maison:https://static.data.gouv.fr/resources/carte-des-loyers-indicateurs-de-loyers-dannonce-par-commune-en-2025/20251211-145039/pred-mai-mef-dhup.csv"
# Recensement INSEE, séries historiques par commune (population, logements, vacance : 2011, 2016, 2022)
# https://www.insee.fr/fr/statistiques/8582555
POPULATION_URL="https://www.insee.fr/fr/statistiques/fichier/8582555/base-cc-serie-historique-2022_csv.zip"
# Sitadel : logements autorisés et commencés, séries mensuelles par commune depuis 2002 (SDES). Serveur lent.
# https://www.data.gouv.fr/datasets/689c430033671e3d26466245/
SITADEL_URL="https://data.statistiques.developpement-durable.gouv.fr/dido/api/v1/datafiles/577a8a66-4157-4787-b00a-031b61afea61/csv"
# Arrêtés de catastrophe naturelle par commune depuis 1982 (base GASPAR), fichier sans ligne d'en-tête
# https://www.data.gouv.fr/datasets/arretes-de-catastrophe-naturelle-par-commune
CATNAT_URL="https://static.data.gouv.fr/resources/arretes-de-catastrophe-naturelle-par-commune/20260720-124514/catnat.csv"
# Exposition au retrait-gonflement des argiles (Géorisques 2025), un shapefile par département (Paris non couvert).
# Rastérisé ici en cellules de 100 m (GDAL) pour que Spark le croise avec les ventes DVF+ par simple jointure.
RGA_BASE="https://files.georisques.fr/argiles/2025"

log() { echo "[init] $*"; }

download() {  # download <url> <fichier>
    if [ -s "$2" ] && [ "$FORCE" != "1" ]; then
        log "déjà présent : $2"
        return
    fi
    mkdir -p "$(dirname "$2")"
    log "téléchargement : $1"
    # --retry-all-errors : recommence aussi après une coupure en cours de transfert (certains serveurs, comme
    # celui de Sitadel, coupent les gros fichiers et n'acceptent pas la reprise)
    curl -fL --retry 10 --retry-delay 5 --retry-all-errors -o "$2.part" "$1"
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

dpe_departement() {  # dpe_departement <dep> : toutes les pages de l'API pour un département, en un CSV
    f="$DATA_DIR/dpe/dpe_$1.csv"
    if [ -s "$f" ] && [ "$FORCE" != "1" ]; then log "déjà présent : $f"; return; fi
    mkdir -p "$DATA_DIR/dpe"
    url="$DPE_API?size=10000&format=csv&select=$DPE_COLONNES&qs=code_departement_ban:$1&sort=_i"
    : > "$f.part"; n=0
    log "téléchargement DPE : département $1"
    while [ -n "$url" ]; do
        curl -fsS --retry 5 --retry-delay 10 -D "$f.entete" -o "$f.page" "$url"
        # première page avec l'en-tête (sans le BOM UTF-8), les suivantes sans
        if [ "$n" = 0 ]; then
            if [ "$(head -c 3 "$f.page" | od -An -tx1 | tr -d ' \n')" = efbbbf ]; then tail -c +4 "$f.page"; else cat "$f.page"; fi >> "$f.part"
        else
            tail -n +2 "$f.page" >> "$f.part"
        fi
        n=$((n + 1))
        url=$(grep -i '^link:' "$f.entete" | sed -n 's/.*<\([^>]*\)>; *rel=next.*/\1/p' | tr -d '\r')
    done
    rm -f "$f.page" "$f.entete"
    mv "$f.part" "$f"
    log "DPE $1 : $n page(s), $(($(wc -l < "$f") - 1)) diagnostics"
}

rga_departement() {  # rga_departement <dep> : shapefile Géorisques -> cellules de 100 m exposées (cx;cy;niveau)
    out="$DATA_DIR/rga/rga_100m_$1.csv"
    if [ -s "$out" ] && [ "$FORCE" != "1" ]; then log "déjà présent : $out"; return; fi
    zip="$DATA_DIR/rga/AleaRG_2025_$1_L93.zip"
    if ! curl -fsS -o /dev/null -I "$RGA_BASE/AleaRG_2025_$1_L93.zip"; then
        log "pas de carte des argiles pour le département $1"; return
    fi
    download "$RGA_BASE/AleaRG_2025_$1_L93.zip" "$zip"
    tmp="$DATA_DIR/rga/tmp_$1"
    rm -rf "$tmp" && mkdir -p "$tmp"
    unzip -o -q "$zip" -d "$tmp"
    shp=$(find "$tmp" -name '*.shp' | head -1)
    # cellule = coordonnée Lambert 93 divisée par 100 (centre de cellule -> indice entier)
    gdal_rasterize -q -l "$(basename "$shp" .shp)" -a niveau -tr 100 100 -tap -ot Byte -init 0 -a_nodata 0 "$shp" "$tmp/rga.tif"
    gdal_translate -q -of XYZ "$tmp/rga.tif" "$tmp/rga.xyz"
    { echo "cx;cy;niveau"; awk '$3 > 0 { printf "%d;%d;%d\n", int($1 / 100), int($2 / 100), $3 }' "$tmp/rga.xyz"; } > "$out.part"
    rm -rf "$tmp"
    mv "$out.part" "$out"
    log "argiles $1 : $(($(wc -l < "$out") - 1)) cellules de 100 m exposées"
}

log "mode $ADRAI_MODE"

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
for f in $CONTOURS_FILES; do
    download "$CONTOURS_BASE/$f" "$DATA_DIR/contours/$f"
done
download "$FISCALITE_URL" "$DATA_DIR/fiscalite/fiscalite_locale_particuliers.csv"
for item in $LOYERS_FILES; do
    annee=${item%%:*}; reste=${item#*:}; type=${reste%%:*}
    download "${reste#*:}" "$DATA_DIR/loyers/$annee/loyers_$type.csv"
done
download "$POPULATION_URL" "$DATA_DIR/population/base-cc-serie-historique-2022_csv.zip"
if [ ! -f "$DATA_DIR/population/.extrait" ] || [ "$FORCE" = "1" ]; then
    unzip -o -q -j "$DATA_DIR/population/base-cc-serie-historique-2022_csv.zip" '*.CSV' '*.csv' -d "$DATA_DIR/population/csv" 2>/dev/null || true
    touch "$DATA_DIR/population/.extrait"
fi
download "$SITADEL_URL" "$DATA_DIR/sitadel/logements_autorises_commences_communes.csv"
download "$CATNAT_URL" "$DATA_DIR/catnat/catnat.csv"
for dep in $DEPARTEMENTS; do
    if [ -n "$LIMITE_MINUTES" ] && [ $(( $(date +%s) - DEBUT_INIT )) -ge $((LIMITE_MINUTES * 60)) ]; then
        log "limite de $LIMITE_MINUTES min atteinte : départements suivants non téléchargés (à partir de $dep)"
        break
    fi
    dpe_departement "$dep"
    rga_departement "$dep"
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
for f in $CONTOURS_FILES; do
    hdfs_put "$DATA_DIR/contours/$f" "/data/raw/contours/$f"
done
hdfs_put "$DATA_DIR/fiscalite/fiscalite_locale_particuliers.csv" "/data/raw/fiscalite/fiscalite_locale_particuliers.csv"
for f in "$DATA_DIR"/loyers/*/*.csv; do
    hdfs_put "$f" "/data/raw/loyers/${f#"$DATA_DIR"/loyers/}"
done
hdfs_put "$DATA_DIR/population/base-cc-serie-historique-2022_csv.zip" "/data/raw/population/base-cc-serie-historique-2022_csv.zip"
for f in "$DATA_DIR"/population/csv/*; do
    hdfs_put "$f" "/data/staging/population/$(basename "$f")"
done
hdfs_put "$DATA_DIR/sitadel/logements_autorises_commences_communes.csv" "/data/raw/sitadel/logements_autorises_commences_communes.csv"
hdfs_put "$DATA_DIR/catnat/catnat.csv" "/data/raw/catnat/catnat.csv"
for dep in $DEPARTEMENTS; do
    [ -s "$DATA_DIR/dpe/dpe_$dep.csv" ] && hdfs_put "$DATA_DIR/dpe/dpe_$dep.csv" "/data/raw/dpe/dpe_$dep.csv"
    if [ -s "$DATA_DIR/rga/rga_100m_$dep.csv" ]; then
        hdfs_put "$DATA_DIR/rga/AleaRG_2025_${dep}_L93.zip" "/data/raw/rga/AleaRG_2025_${dep}_L93.zip"
        hdfs_put "$DATA_DIR/rga/rga_100m_$dep.csv" "/data/staging/rga/rga_100m_$dep.csv"
    fi
done
# Tables de référence : même arborescence que data/ref/ du dépôt (villes.csv, assurance/*.csv)
for f in "$REF_DIR"/*.csv "$REF_DIR"/*/*.csv; do
    [ -f "$f" ] || continue
    hdfs_put "$f" "/data/ref/${f#"$REF_DIR"/}"
done

log "terminé"
