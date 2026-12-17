#!/bin/sh
# Lance les jobs Spark de la partie "où acheter en France ?" sur le cluster (master + 2 workers),
# depuis le conteneur jupyter, puis le contrôle qualité. S'arrête à la première erreur.
#
#   sh scripts/run_jobs.sh                -> toute la chaîne (batch + temps réel + dashboard)
#   sh scripts/run_jobs.sh dvfplus        -> un seul job (voir JOBS ci-dessous)
#   sh scripts/run_jobs.sh temps_reel     -> (re)lance le flux Hub'Eau -> Kafka -> Spark Streaming
#   sh scripts/run_jobs.sh dashboard      -> (re)lance Bien Placé sur http://localhost:8051 (tableau de bord : /tableau-de-bord)
#
# Mode (fichier .env, ou variable d'environnement qui a priorité) :
#   ADRAI_MODE=test  -> 4 villes de l'étude ;  ADRAI_MODE=prod -> toutes les communes de France
#   ex. ponctuel : ADRAI_MODE=prod sh scripts/run_jobs.sh
#
# Anciens jobs, hors chaîne par défaut (sujet recentré, prime d'assurance et météo abandonnées) :
# assurance, croisement (lit /noaa/resultats de la partie météo), graphes. Lançables à la main.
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

JOBS="referentiel dvf stats dvfplus dpe fiscalite loyers demographie risques synthese qualite"

present() {   # données brutes chargées par init ?
    if ! docker compose exec -T namenode hdfs dfs -test -e "$1" 2>/dev/null; then
        echo "Données absentes de HDFS ($1) : relancer le conteneur init ('docker compose up init')." >&2
        exit 1
    fi
}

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
        dpe)         present /data/raw/dpe && submit dpe/dpe_communes.py ;;                  # passoires thermiques (ADEME)
        fiscalite)   present /data/raw/fiscalite && submit fiscalite/taxe_fonciere.py ;;    # taux de taxe foncière (DGFiP)
        loyers)      present /data/raw/loyers && submit loyers/loyers_communes.py ;;         # carte des loyers (ANIL)
        demographie) present /data/staging/population && submit demographie/population_construction.py ;;  # INSEE + Sitadel
        risques)     present /data/raw/catnat && submit risques/risques_communes.py ;;       # Cat Nat (GASPAR) + argiles x ventes
        synthese)    submit synthese/fiche_communes.py ;;                                    # une ligne par commune, tous indicateurs
        temps_reel)                                          # producteur Hub'Eau -> Kafka -> Spark Streaming (tâche de fond)
            docker compose exec -T jupyter pkill -f "$SRC/temps_reel/" || true
            docker compose exec -d -e ADRAI_MODE="$ADRAI_MODE" jupyter sh -c \
                "python $SRC/temps_reel/producteur_hubeau.py > /tmp/adrai_producteur_hubeau.log 2>&1"
            docker compose exec -d -e ADRAI_MODE="$ADRAI_MODE" jupyter sh -c \
                "spark-submit --master spark://spark-master:7077 --conf spark.cores.max=1 --executor-memory 512m \
                 $SRC/temps_reel/crues_streaming.py > /tmp/adrai_crues_streaming.log 2>&1"
            echo "=== temps réel lancé (journaux : /tmp/adrai_*.log dans le conteneur jupyter)" ;;
        assurance) submit assurance/prime_estimee.py ;;       # ancien : prime estimée (hors chaîne)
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
            echo "=== Bien Placé : http://localhost:8051 · tableau de bord : http://localhost:8051/tableau-de-bord · météo : http://localhost:8050" ;;
        *) echo "Job inconnu : $1 ($JOBS | temps_reel | assurance | croisement | graphes)" >&2; exit 2 ;;
    esac
}

if [ $# -gt 0 ]; then
    for j in "$@"; do job "$j"; done
else
    for j in $JOBS temps_reel dashboard; do job "$j"; done
fi
if [ "$ADRAI_MODE" = prod ]; then
    echo "Résultats : HDFS /data/processed/france/<dataset>/ (Parquet) et data/processed/france/<dataset>/ (CSV)"
else
    echo "Résultats : HDFS /data/processed/<dataset>/ (Parquet) et data/processed/<dataset>/ (CSV)"
fi
