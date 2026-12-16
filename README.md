# ADRAI

**Aide Décisionnelle et Risque Assurantiel Immobilier**

ADRAI est un projet d'aide à la décision pour évaluer le risque assurantiel des biens immobiliers. Il exploite des données immobilières et des données de risque (sinistres, aléas naturels, localisation, caractéristiques du bien) pour aider un assureur à estimer le niveau de risque d'un bien et à orienter ses décisions de souscription et de tarification.

Projet de groupe réalisé dans le cadre du Master IA (module Spark).

---

## Objectifs

- Collecter, nettoyer et rassembler des données immobilières et des données de risque à grande échelle avec **Apache Spark**
- Analyser les facteurs qui influencent le risque assurantiel d'un bien
- Construire un indicateur ou un modèle de scoring du risque
- Présenter les résultats sous une forme utile à la décision (indicateurs, visualisations)

## Stack technique

| Outil                  | Usage                            |
| ---------------------- | -------------------------------- |
| Apache Spark / PySpark | Traitement distribué des données |
| HDFS                   | Stockage distribué des fichiers bruts, CSV et résultats |
| Apache Kafka           | Ingestion des données temps réel |
| Docker Compose         | Lancement de toute l'architecture |
| Python                 | Analyse, modélisation            |
| Spark MLlib            | Modèles de machine learning      |
| Jupyter Notebook       | Exploration et restitution       |

## Structure du projet

```text
ADRAI_project/
├── docker-compose.yml           # HDFS, Spark (master + 2 workers), Kafka, Jupyter
├── docker-compose.override.yml  # ajoute le service init (données immobilières et assurance)
├── docker/                      # image Spark + Jupyter
├── work/                        # partie météo (NOAA) : code, notebook, temps réel, dashboard
│   └── README.md                # documentation de la partie météo
├── src/                         # partie immobilier + assurance, un dossier par dataset
│   ├── dvf/                     # DVF Etalab (2021-2025)
│   ├── dvfplus/                 # DVF+ Cerema (2014-2026)
│   ├── stats_dvf/               # Statistiques DVF Etalab (mensuel)
│   ├── assurance/               # prime d'assurance estimée
│   ├── croisement/              # croisement météo × prix × prime
│   ├── graphes/                 # graphiques PNG (lecture : docs/croisement.md)
│   ├── dashboard/               # dashboard global + carte (http://localhost:8051)
│   ├── prix/                    # méthode de calcul du prix au m² (commune DVF / DVF+)
│   ├── controle/                # contrôle qualité
│   └── commun.py                # configuration et chemins HDFS
├── scripts/
│   ├── init.sh                  # téléchargement des données -> volume -> HDFS
│   └── run_jobs.sh              # lance les jobs Spark immobilier + assurance
├── data/
│   ├── ref/                     # tables saisies à la main (versionnées), dont ref/assurance/
│   ├── raw/                     # non versionné
│   └── processed/               # résultats CSV par dataset (non versionné)
├── docs/                        # sujet, brief, documentation de la partie immobilier + assurance
├── members.md
└── README.md
```

## Installation

```bash
git clone https://github.com/calebModeste/ADRAI_project.git
cd ADRAI_project
docker compose up -d --build     # construit l'image Spark et démarre toute l'architecture
docker compose logs -f init      # attendre "[init] terminé" (données immobilières, ≈ 1,3 Go)
```

Prérequis : Docker Desktop (≈ 8 Go de RAM alloués, ≈ 10 Go de disque). Python et Java tournent dans les conteneurs.
Les ports 8888, 9000, 9870, 8080, 8050, 8051 et 4040 doivent être libres.

| Interface | Adresse |
| --------- | ------- |
| JupyterLab | <http://localhost:8888> |
| Spark | <http://localhost:8080> |
| HDFS | <http://localhost:9870> |
| Dashboard météo (temps réel) | <http://localhost:8050> |
| Dashboard global (prix, prime, météo, carte) | <http://localhost:8051> |

## Utilisation

**Partie météo** (détail dans [work/README.md](work/README.md)) :

```bash
docker exec -it noaa_jupyter bash
cd work
python ingestion.py               # NOAA -> HDFS /noaa/brut
spark-submit nettoyage.py
spark-submit evenements.py
spark-submit agregats.py
```

**Partie immobilier + assurance** (détail dans [docs/prix-assurance.md](docs/prix-assurance.md)) :

```bash
sh scripts/run_jobs.sh            # tous les jobs + graphiques + contrôle qualité + dashboard (≈ 4 min 30), après la partie météo
sh scripts/run_jobs.sh dvfplus    # un seul job : referentiel | dvf | stats | dvfplus | assurance | croisement | graphes | qualite | dashboard
sh scripts/run_jobs.sh dashboard  # (re)lance seulement le dashboard global : http://localhost:8051
```

**Mode test ou prod** (fichier [.env](.env), variable `ADRAI_MODE`) :

| | `test` (par défaut) | `prod` |
| --- | --- | --- |
| Périmètre | les 4 villes de l'étude ([data/ref/villes.csv](data/ref/villes.csv)) | toutes les communes de France (≈ 35 000) |
| DVF+ téléchargé | 3 régions (≈ 0,5 Go compressés) | 17 régions (≈ 1,6 Go compressés) |
| Résultats | HDFS `/data/processed/`, local `data/processed/` | HDFS `/data/processed/france/`, local `data/processed/france/` |
| Carte du dashboard | les 4 villes, puis leurs communes | départements, puis communes de chaque département |

Le croisement avec la météo porte toujours sur les 4 villes de l'étude, les seules où la partie météo a une station.
Pour changer de mode : modifier `ADRAI_MODE` dans `.env`, puis `docker compose up -d` (l'init télécharge ce qui manque) et `sh scripts/run_jobs.sh`.
Les résultats des deux modes coexistent : repasser en test ne refait rien.

## Groupe

| Membre                    | GitHub                                           |
| ------------------------- | ------------------------------------------------ |
| **Tsiba Modeste Caleb N** | [@calebModeste](https://github.com/calebModeste) |
| **James MBA FONGANG**     | [@jamesMBA](https://github.com/Lexinvoice)       |

---

_Projet académique – Master IA_
