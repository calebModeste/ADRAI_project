#!/bin/sh
# Lance les jobs Spark de la partie "prix + assurance" sur le cluster (master + 2 workers),
# depuis le conteneur jupyter, puis le contrôle qualité. S'arrête à la première erreur.
#
#   sh scripts/run_jobs.sh                -> toute la chaîne, périmètre de data/ref/villes.csv
#   sh scripts/run_jobs.sh dvfplus        -> un seul job (referentiel | dvf | stats | dvfplus | assurance | croisement | graphes | qualite | dashboard)
#   sh scripts/run_jobs.sh dashboard      -> (re)lance le dashboard global sur http://localhost:8051
#
# Mode (fichier .env, ou variable d'environnement qui a priorité) :
#   ADRAI_MODE=test  -> 4 villes de l'étude ;  ADRAI_MODE=prod -> toutes les communes de France
#   ex. ponctuel : ADRAI_MODE=prod sh scripts/run_jobs.sh
#
# Le job "croisement" lit les résultats de la partie météo (HDFS /noaa/resultats) : lancer d'abord
# le pipeline météo (voir work/README.md).
#
# Prérequis : "docker compose up -d --build" et le conteneur "init" terminé sans erreur.
set -eu
export MSYS_NO_PATHCONV=1   # Git Bash sous Windows : ne pas réécrire les chemins /opt/...
cd "$(dirname "$0")/.."

SRC=/opt/project/src
if [ -z "${ADRAI_MODE:-}" ] && [ -f .env ]; then
    ADRAI_MODE=$(sed -n 's/^ADRAI_MODE=//p' .env | tr -d '\r ' | tail -1)
fi
ADRAI_MODE=${ADRAI_MODE:-test}
case "$ADRAI_MODE" in test|prod) ;; *) echo "ADRAI_MODE doit valoir test ou prod (reçu : $ADRAI_MODE)" >&2; exit 2 ;; esac
echo "=== mode $ADRAI_MODE"

if ! docker compose ps --status running --services | grep -qx jupyter; then
    echo "Le conteneur jupyter ne tourne pas : lancer d'abord 'docker compose up -d --build'." >&2
    exit 1
fi
init_id=$(docker compose ps -a -q init)
if [ -z "$init_id" ] || [ "$(docker inspect -f '{{.State.Status}} {{.State.ExitCode}}' "$init_id")" != "exited 0" ]; then
    echo "Le conteneur init n'a pas fini sans erreur : voir 'docker compose logs init'." >&2
    exit 1
fi

# Mode prod : init doit avoir chargé toutes les régions DVF+ et les contours (relancé avec ADRAI_MODE=prod)
for chemin in /data/raw/contours/communes-100m.geojson.gz /data/staging/dvfplus/region=R084; do
    [ "$ADRAI_MODE" = test ] && [ "$chemin" != /data/raw/contours/communes-100m.geojson.gz ] && continue
    if ! docker compose exec -T namenode hdfs dfs -test -e "$chemin" 2>/dev/null; then
        echo "Données du mode $ADRAI_MODE absentes de HDFS ($chemin) : relancer 'docker compose up -d' (init) après avoir réglé ADRAI_MODE dans .env." >&2
        exit 1
    fi
done

submit() {
    echo "=== $1"
    docker compose exec -T -e ADRAI_MODE="$ADRAI_MODE" jupyter spark-submit \
        --master spark://spark-master:7077 \
        --conf spark.cores.max=4 \
        --executor-memory 1g \
        "$SRC/$1"
}

job() {
    case "$1" in
        referentiel) submit referentiel/communes_contours.py ;;   # communes, départements, contours (carte, périmètre prod)
        dvf)       submit dvf/dvf_prix_communes.py ;;
        stats)     submit stats_dvf/stats_dvf_mensuel.py ;;
        dvfplus)   submit dvfplus/dvfplus_prix_communes.py ;;   # utilise le résultat de "dvf" pour son contrôle
        assurance) submit assurance/prime_estimee.py ;;       # utilise le résultat de "dvfplus"
        croisement)
            if ! docker compose exec -T namenode hdfs dfs -test -d /noaa/resultats/episodes 2>/dev/null; then
                echo "Résultats météo absents de HDFS (/noaa/resultats/episodes) : lancer d'abord le pipeline météo (work/README.md)." >&2
                exit 1
            fi
            submit croisement/meteo_prix.py ;;                 # météo x prix x prime
        graphes)   submit graphes/graphes_prix.py ;;           # PNG dans data/processed/graphes/ et HDFS
        qualite)   submit controle/qualite.py ;;
        dashboard)                                           # serveur web, lit les résultats dans HDFS
            docker compose exec -T jupyter pkill -f "$SRC/dashboard/app.py" || true
            docker compose exec -d -e ADRAI_MODE="$ADRAI_MODE" jupyter python "$SRC/dashboard/app.py"
            echo "=== dashboard : http://localhost:8051 (météo temps réel : http://localhost:8050)" ;;
        *) echo "Job inconnu : $1 (referentiel | dvf | stats | dvfplus | assurance | croisement | graphes | qualite | dashboard)" >&2; exit 2 ;;
    esac
}

if [ $# -gt 0 ]; then
    for j in "$@"; do job "$j"; done
else
    for j in referentiel dvf stats dvfplus assurance croisement graphes qualite dashboard; do job "$j"; done
fi
if [ "$ADRAI_MODE" = prod ]; then
    echo "Résultats : HDFS /data/processed/france/<dataset>/ (Parquet) et data/processed/france/<dataset>/ (CSV)"
else
    echo "Résultats : HDFS /data/processed/<dataset>/ (Parquet) et data/processed/<dataset>/ (CSV)"
fi
