# Bien Placé

**Où acheter en France ?** Prix, coût de détention, dynamique et risques, commune par commune.

Bien Placé (anciennement ADRAI, *Aide Décisionnelle et Risque Assurantiel Immobilier*) aide un acheteur, qu'il veuille
y vivre ou louer, à choisir une commune. Pour chacune des ≈ 35 000 communes de France, il réunit le prix au m², le
rendement locatif brut, le coût de détention (taxe foncière, passoires thermiques), la dynamique (population,
construction) et les risques (catastrophes naturelles, sols argileux, crues en temps réel), et situe chaque indicateur
parmi toutes les communes de France.

L'application **Bien Placé** (<http://localhost:8051>) donne la fiche d'une commune et compare jusqu'à 3 communes ; un
**tableau de bord** détaillé (<http://localhost:8051/tableau-de-bord>) montre la carte, les séries et les contrôles.
Méthode, sources et limites : [docs/ou-acheter.md](docs/ou-acheter.md).

Projet de groupe réalisé dans le cadre du Master IA (module Spark). Le projet portait au départ sur le risque
assurantiel ; il a été recentré sur l'achat, faute de prime d'assurance publiée par commune.

---

## Objectifs

- Collecter, nettoyer et rassembler à grande échelle, avec **Apache Spark**, des données immobilières (ventes DVF+,
  loyers, DPE, fiscalité, démographie) et des données de risque (arrêtés Cat Nat, argiles, cours d'eau)
- Calculer, pour chaque commune, des indicateurs comparables et les situer parmi toutes les communes de France
- Suivre en temps réel la hauteur des cours d'eau (Kafka + Spark Streaming)
- Présenter les résultats sous une forme utile à la décision : application de recherche et tableau de bord
- Plus tard : un modèle de score à partir de la table de synthèse (non commencé)

## Stack technique

| Outil                  | Usage                            |
| ---------------------- | -------------------------------- |
| Apache Spark / PySpark | Traitement distribué des données (batch) |
| Spark Structured Streaming | Calcul en continu sur les hauteurs des cours d'eau |
| HDFS                   | Stockage distribué des fichiers bruts, CSV et résultats |
| Apache Kafka           | Ingestion des données temps réel |
| Docker Compose         | Lancement de toute l'architecture |
| Python (pyarrow, Chart.js, Leaflet) | Application Bien Placé et tableau de bord |
| Jupyter Notebook       | Exploration et restitution       |

### Pourquoi cette stack

- **HDFS** : les données brutes dépassent 2 Go (DVF+ ≈ 1,6 Go compressés en prod, Sitadel plus de 500 Mo, 16 millions
  de DPE) et mêlent des CSV, des archives ZIP, des shapefiles et du JSON. HDFS les stocke telles quelles (`/data/raw`),
  à côté des fichiers préparés (`/data/staging`) et des résultats en Parquet (`/data/processed`), lisibles par tous les
  conteneurs.
- **Spark** : les jointures qui font le projet sont lourdes. Rattacher des millions de ventes géolocalisées à une grille
  de 100 m d'aléa argile, ou agréger 16 millions de DPE par commune, ne tient pas dans pandas sur un portable. Spark
  répartit ce travail sur deux workers et ne lit que les colonnes utiles du Parquet.
- **Kafka + Spark Structured Streaming** : les hauteurs des cours d'eau arrivent en continu. Kafka sépare la collecte
  (producteur Hub'Eau) du calcul (Spark) : si Spark s'arrête, les mesures attendent dans le topic, et le point de reprise
  dans HDFS évite de les compter deux fois.
- **Docker Compose** : toute l'architecture (HDFS, Spark, Kafka, Jupyter, téléchargement) démarre en une commande, à
  l'identique sur chaque machine du groupe.
- **Application et tableau de bord en Python sans framework** : le serveur lit les résultats Parquet directement dans HDFS (WebHDFS + pyarrow). Rien
  n'est recopié, et aucune vente individuelle ne sort de HDFS.

## Structure du projet

```text
ADRAI_project/
├── docker-compose.yml           # HDFS, Spark (master + 2 workers), Kafka, Jupyter
├── docker-compose.override.yml  # ajoute le service init (téléchargement des données Bien Placé)
├── docker/                      # image Spark + Jupyter
├── work/                        # partie météo (NOAA) : code, notebook, temps réel, dashboard
│   └── README.md                # documentation de la partie météo
├── src/                         # partie Bien Placé, un dossier par dataset
│   ├── referentiel/             # communes, départements, contours (carte, périmètre prod)
│   ├── dvf/                     # DVF Etalab (2021-2025)
│   ├── dvfplus/                 # DVF+ Cerema (2014-2025) : prix, ventes géolocalisées
│   ├── stats_dvf/               # Statistiques DVF Etalab (mensuel)
│   ├── dpe/                     # DPE ADEME : passoires thermiques
│   ├── fiscalite/               # taux de taxe foncière (DGFiP)
│   ├── loyers/                  # carte des loyers (ANIL)
│   ├── demographie/             # population (INSEE) et construction (Sitadel)
│   ├── risques/                 # arrêtés Cat Nat (GASPAR) et argiles (BRGM) × ventes
│   ├── synthese/                # une ligne par commune, tous les indicateurs
│   ├── temps_reel/              # Hub'Eau -> Kafka -> Spark Streaming (crues)
│   ├── dashboard/               # application Bien Placé (/) et tableau de bord (/tableau-de-bord), port 8051
│   ├── assurance/, croisement/, graphes/   # anciens jobs (prime, météo × prix), hors chaîne par défaut
│   ├── prix/                    # méthode de calcul du prix au m² (commune DVF / DVF+)
│   ├── controle/                # contrôle qualité
│   └── commun.py                # configuration et chemins HDFS
├── scripts/
│   ├── init.sh                  # téléchargement des données -> volume -> HDFS
│   └── run_jobs.sh              # lance les jobs Spark (batch + temps réel) et le dashboard
├── data/
│   ├── ref/                     # tables saisies à la main (versionnées), dont ref/assurance/
│   ├── raw/                     # non versionné
│   └── processed/               # résultats CSV par dataset (non versionné)
├── docs/                        # sujet, brief, méthode (ou-acheter.md, prix-assurance.md)
├── members.md
└── README.md
```

## Installation

```bash
git clone https://github.com/calebModeste/ADRAI_project.git
cd ADRAI_project
docker compose up -d --build     # construit l'image Spark et démarre toute l'architecture
docker compose logs -f init      # attendre "[init] terminé" (DVF+, DPE, Sitadel, argiles… ≈ 4 Go en test, 2 à 3 h de plus en prod)
```

Prérequis : Docker Desktop (≈ 8 Go de RAM alloués, ≈ 10 Go de disque). Python et Java tournent dans les conteneurs.
Les ports 8888, 9000, 9870, 8080, 8050, 8051 et 4040 doivent être libres.

| Interface | Adresse |
| --------- | ------- |
| JupyterLab | <http://localhost:8888> |
| Spark | <http://localhost:8080> |
| HDFS | <http://localhost:9870> |
| Dashboard météo (temps réel) | <http://localhost:8050> |
| Application Bien Placé (recherche, fiche commune, comparateur) | <http://localhost:8051> |
| Tableau de bord détaillé (carte, graphiques, contrôles) | <http://localhost:8051/tableau-de-bord> |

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

**Partie Bien Placé** (détail dans [docs/ou-acheter.md](docs/ou-acheter.md)) :

```bash
sh scripts/run_jobs.sh             # tous les jobs batch + contrôle qualité, puis temps réel et dashboard
sh scripts/run_jobs.sh dpe         # un seul job : referentiel | dvf | stats | dvfplus | dpe | fiscalite | loyers
                                   #   | demographie | risques | synthese | qualite | temps_reel | dashboard
sh scripts/run_jobs.sh temps_reel  # (re)lance le flux Hub'Eau -> Kafka -> Spark Streaming (tâche de fond)
sh scripts/run_jobs.sh dashboard   # (re)lance seulement Bien Placé et le tableau de bord : http://localhost:8051
```

**Mode test ou prod** (fichier [.env](.env), variable `ADRAI_MODE`) :

| | `test` (par défaut) | `prod` |
| --- | --- | --- |
| Périmètre | les 4 villes de l'étude ([data/ref/villes.csv](data/ref/villes.csv)) | toutes les communes de France (≈ 35 000) |
| DVF+ téléchargé | 3 régions (≈ 0,5 Go compressés) | 17 régions (≈ 1,6 Go compressés) |
| DPE et argiles | départements des 4 villes (31, 34, 35, 75) | tous les départements |
| Crues temps réel | stations des 4 départements | toutes les stations en service |
| Résultats | HDFS `/data/processed/`, local `data/processed/` | HDFS `/data/processed/france/`, local `data/processed/france/` |
| Carte du dashboard | les 4 villes, puis leurs communes | départements, puis communes de chaque département |
| Bien Placé (recherche, fiche, comparateur) | communes des 4 départements ; positions calculées sur ce périmètre | toutes les communes ; positions parmi toutes les communes de France |
| Accueil du tableau de bord | cartes et graphiques des 4 villes | les 8 villes les plus peuplées (Paris, Marseille, Lyon, Toulouse, Nice, Nantes, Montpellier, Strasbourg) ; les autres communes s'ouvrent par la recherche ou la carte |
| Tableau des crues | stations des 4 départements | les 20 plus fortes hausses de France |

Pour changer de mode : modifier `ADRAI_MODE` dans `.env`, puis `docker compose up -d` (l'init télécharge ce qui manque) et `sh scripts/run_jobs.sh`.
Les résultats des deux modes coexistent : repasser en test ne refait rien.

**Arrêter et reprendre** :

```bash
docker compose stop              # arrête tout, conteneurs et volumes conservés (les données restent dans HDFS)
docker compose up -d             # redémarre ; l'init reprend le téléchargement là où il s'était arrêté
sh scripts/run_jobs.sh temps_reel dashboard   # relance le flux crues et l'application (non relancés automatiquement)
```

Les processus temps réel de la partie météo se relancent comme indiqué dans [work/README.md](work/README.md).
`docker compose down -v` supprime aussi les volumes : tout serait à retélécharger.

## Groupe

| Membre                    | GitHub                                           |
| ------------------------- | ------------------------------------------------ |
| **Tsiba Modeste Caleb N** | [@calebModeste](https://github.com/calebModeste) |
| **James MBA FONGANG**     | [@jamesMBA](https://github.com/Lexinvoice)       |

---

_Bien Placé (anciennement ADRAI) – projet académique, Master IA_
