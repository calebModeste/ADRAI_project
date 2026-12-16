#!/bin/sh
# Lance les jobs Spark "prix + assurance" sur le cluster (master + 2 workers) depuis le conteneur jupyter.
# À lancer après "docker compose up -d --build" et la fin du conteneur "init".
#   sh scripts/run_jobs.sh            -> périmètre de data/ref/villes.csv (4 villes)
#   sh scripts/run_jobs.sh --france   -> prix pour toutes les communes
set -eu
export MSYS_NO_PATHCONV=1   # Git Bash sous Windows : ne pas réécrire les chemins /opt/...

submit() {
    docker compose exec -T jupyter spark-submit \
        --master spark://spark-master:7077 \
        --conf spark.cores.max=4 \
        --executor-memory 1g \
        "$@"
}

submit /opt/project/src/prix/dvf_prix_communes.py "$@"
submit /opt/project/src/prix/stats_dvf_mensuel.py
submit /opt/project/src/prix/dvfplus_prix_communes.py
submit /opt/project/src/assurance/prime_estimee.py
echo "Résultats : HDFS /data/processed/ (Parquet) et data/processed/ (CSV)"
