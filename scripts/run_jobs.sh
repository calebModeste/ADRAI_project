#!/bin/sh
# Lance les jobs Spark de la partie "prix + assurance" sur le cluster (master + 2 workers),
# depuis le conteneur jupyter, puis le contrôle qualité. S'arrête à la première erreur.
#
#   sh scripts/run_jobs.sh                -> toute la chaîne, périmètre de data/ref/villes.csv
#   sh scripts/run_jobs.sh dvfplus        -> un seul job (dvf | stats | dvfplus | assurance | croisement | graphes | qualite | dashboard)
#   sh scripts/run_jobs.sh dashboard      -> (re)lance le dashboard global sur http://localhost:8051
#
# Le job "croisement" lit les résultats de la partie météo (HDFS /noaa/resultats) : lancer d'abord
# le pipeline météo (voir work/README.md).
#
# Prérequis : "docker compose up -d --build" et le conteneur "init" terminé sans erreur.
set -eu
export MSYS_NO_PATHCONV=1   # Git Bash sous Windows : ne pas réécrire les chemins /opt/...
cd "$(dirname "$0")/.."

SRC=/opt/project/src

if ! docker compose ps --status running --services | grep -qx jupyter; then
    echo "Le conteneur jupyter ne tourne pas : lancer d'abord 'docker compose up -d --build'." >&2
    exit 1
fi
init_id=$(docker compose ps -a -q init)
if [ -z "$init_id" ] || [ "$(docker inspect -f '{{.State.Status}} {{.State.ExitCode}}' "$init_id")" != "exited 0" ]; then
    echo "Le conteneur init n'a pas fini sans erreur : voir 'docker compose logs init'." >&2
    exit 1
fi

submit() {
    echo "=== $1"
    docker compose exec -T jupyter spark-submit \
        --master spark://spark-master:7077 \
        --conf spark.cores.max=4 \
        --executor-memory 1g \
        "$SRC/$1"
}

job() {
    case "$1" in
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
            docker compose exec -d jupyter python "$SRC/dashboard/app.py"
            echo "=== dashboard : http://localhost:8051 (météo temps réel : http://localhost:8050)" ;;
        *) echo "Job inconnu : $1 (dvf | stats | dvfplus | assurance | croisement | graphes | qualite | dashboard)" >&2; exit 2 ;;
    esac
}

if [ $# -gt 0 ]; then
    for j in "$@"; do job "$j"; done
else
    for j in dvf stats dvfplus assurance croisement graphes qualite dashboard; do job "$j"; done
fi
echo "Résultats : HDFS /data/processed/<dataset>/ (Parquet) et data/processed/<dataset>/ (CSV)"
