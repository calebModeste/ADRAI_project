# Phénomènes météo extrêmes 2021-2025

Paris, Rennes, Toulouse et Montpellier, avec les données de la NOAA.

Le but est de repérer les catastrophes naturelles d'origine météo (canicules, fortes pluies, tempêtes, grand froid, orages, grêle, neige, sécheresse) sur 2021-2025, de les comparer entre les 4 villes, et de suivre la situation en temps réel.

## Architecture

```
            NOAA (internet)
   ┌───────────────┴────────────────┐
   │ historique 2021-2025           │ temps réel (METAR, toutes les 5 min)
   │ GHCN-Daily / GSOD / ISD-Lite   │
   ▼                                ▼
ingestion.py                 producteur_metar.py
   │                                │
   ▼                                ▼
HDFS /noaa/brut                Kafka topic "metar"
   │                                │
   ▼  Spark (master + 2 workers)    ▼  Spark Structured Streaming
nettoyage.py  -> /noaa/propre   alertes_streaming.py
evenements.py -> /noaa/resultats    ├─> Kafka topic "alertes"
agregats.py   -> /noaa/resultats    ├─> HDFS /noaa/temps_reel/alertes
   │                                └─> HDFS /noaa/temps_reel/observations
   ▼                                │
graphes.ipynb -> PNG dans HDFS /noaa/graphes
   │                                │
   └──────────────► dashboard ◄─────┘
                 (localhost:8050)
```

- **Stockage distribué** : HDFS. Les fichiers bruts y sont gardés tels qu'ils sont téléchargés (CSV, archives `.gz` d'ISD-Lite, documentation PDF), ainsi que les tables propres (parquet), les résultats (parquet, JSON, CSV) et les graphiques (PNG).
- **Traitement** : toutes les transformations et agrégations tournent sur Spark (`spark://spark-master:7077`, 2 workers de 2 cœurs).
- **Temps réel** : les observations METAR passent par Kafka, puis Spark Streaming les traite.

Rien n'est téléchargé sur le PC : `ingestion.py` envoie les fichiers directement de la NOAA vers HDFS. L'ensemble fait environ 20 Mo.

## Données NOAA

| Source | Contenu | Utilisé pour |
|---|---|---|
| GHCN-Daily | Tmax, Tmin, pluie par jour | canicule, grand froid, fortes pluies, sécheresse |
| GSOD | rafales, vent max, indicateurs brouillard / pluie / neige / grêle / orage / tornade | tempêtes, orages, grêle, neige |
| ISD-Lite (`.gz`) | température, vent et pluie heure par heure | heures au-dessus de 35 °C, pluie la plus forte en 1 h |
| METAR (aviationweather.gov) | observations des aéroports toutes les 30 min | temps réel |

Une station par ville, la même pour toutes les sources :

| Ville | Station | GHCN | GSOD / ISD | METAR |
|---|---|---|---|---|
| Paris | Orly | FRM00007149 | 071490 | LFPO |
| Rennes | Saint-Jacques | FR000007130 | 071300 | LFRN |
| Toulouse | Blagnac | FR000007630 | 076300 | LFBO |
| Montpellier | Fréjorgues | FRE00106207 | 076430 | LFMT |

**Limite** : GSOD et ISD-Lite s'arrêtent au 24/08/2025 chez la NOAA. GHCN-Daily est complet jusqu'au 31/12/2025. Pour 2025, les orages, la grêle, la neige et les tempêtes sont donc incomplets. Pour Paris on prend Orly, car Paris-Montsouris s'arrête en janvier 2025 dans les données NOAA.

## Définitions

| Phénomène | Règle |
|---|---|
| Canicule | moyenne sur 3 jours des Tmax **et** des Tmin au-dessus des seuils Météo-France du département : Paris 31/21, Toulouse 36/21, Rennes 34/20, Montpellier 35/22 |
| Fortes pluies | 40 mm ou plus en un jour |
| Tempête | rafale de 90 km/h ou plus |
| Grand froid | Tmin de -5 °C ou moins |
| Orage, grêle, neige | indicateurs GSOD (et neige au sol pour la neige) |
| Sécheresse | 25 jours de suite ou plus avec moins de 1 mm de pluie |

Les jours qui se suivent forment un épisode (début, fin, durée, intensité). Les seuils sont dans `work/config.py`.

## Lancer le projet

```bash
docker compose up -d --build
```

| Service | Adresse |
|---|---|
| JupyterLab | http://localhost:8888 |
| Spark | http://localhost:8080 |
| HDFS | http://localhost:9870 |
| Dashboard | http://localhost:8050 |

Les scripts se lancent dans le conteneur `noaa_jupyter`. Attendre que le namenode soit prêt, environ 1 minute après le démarrage.

```bash
docker exec -it noaa_jupyter bash
cd work

# historique
python ingestion.py               # NOAA -> HDFS /noaa/brut
spark-submit nettoyage.py         # brut -> /noaa/propre (parquet)
spark-submit evenements.py        # detection des episodes
spark-submit agregats.py          # agregations -> /noaa/resultats

# temps reel (laisser tourner)
nohup python temps_reel/producteur_metar.py > logs/producteur.log 2>&1 &
nohup spark-submit temps_reel/alertes_streaming.py > logs/streaming.log 2>&1 &

# dashboard
nohup python dashboard/app.py > logs/dashboard.log 2>&1 &
```

Les graphiques sont dans `work/graphes.ipynb`, à ouvrir dans JupyterLab.

## Fichiers

```
docker-compose.yml        HDFS, Spark (master + 2 workers), Kafka, Jupyter
docker/Dockerfile         image Spark + kafka-python + hdfs
work/
  config.py               villes, stations, seuils, chemins HDFS
  ingestion.py            telechargement NOAA -> HDFS
  nettoyage.py            Spark : conversion des unites, jointure des sources
  evenements.py           Spark : jours extremes et episodes
  agregats.py             Spark : reponses aux questions
  graphes.ipynb           graphiques (aussi enregistres en PNG dans HDFS)
  temps_reel/
    producteur_metar.py   METAR NOAA -> Kafka
    alertes_streaming.py  Spark Streaming : Kafka -> alertes
  dashboard/
    app.py, index.html    tableau de bord
```

## Ce qu'on trouve

1. **Quelle ville est la plus touchée ?** Les orages sont le phénomène dangereux le plus fréquent partout. Montpellier concentre les extrêmes méditerranéens : plus de la moitié des jours de fortes pluies, les 3 seuls jours au-dessus de 100 mm, et 479 jours de sécheresse. Toulouse a le plus de jours de canicule (21). Paris et Rennes sont plus exposés à la neige et au grand froid.
2. **La chaleur augmente-t-elle ?** 2022 et 2025 sont les années avec le plus de jours à 35 °C. En 2022 même Rennes atteint 40,5 °C (18 juillet). Le record de la période est de 42,4 °C à Toulouse le 23/08/2023.
3. **Quelle saison ?** Canicules de juin à août, orages de mai à septembre, grand froid et neige de décembre à février, tempêtes surtout en mars, fortes pluies plutôt de septembre à décembre.
4. **Épisodes marquants retrouvés dans les données :**
   - tempête Ciarán à Rennes le 02/11/2023 (rafale de 100 km/h) ;
   - canicules d'août 2023 et d'août 2025 à Toulouse (6 jours chacune) ;
   - 110,8 mm à Montpellier le 06/09/2022 ;
   - 43 jours sans pluie à Rennes à l'été 2022.
5. **Pluie** : 2022 est sèche dans les 4 villes. Montpellier passe de -52 % en 2023 à +41 % en 2025.

À noter : avec la définition officielle, Paris-Orly n'a aucun épisode de canicule. Les nuits y restent sous 21 °C, alors que le seuil Météo-France est calé sur Paris-Montsouris, en pleine ville et plus chaud la nuit. Les journées très chaudes se voient quand même : 40,3 °C le 19/07/2022.
