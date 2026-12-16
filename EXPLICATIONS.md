# Comment marche le projet

## L'idée en deux phrases

On récupère les données météo de la NOAA (l'agence météo américaine, qui publie des données du monde entier) pour Paris, Rennes, Toulouse et Montpellier entre 2021 et 2025. Avec ces données, on repère les catastrophes naturelles liées à la météo (canicules, tempêtes, fortes pluies, etc.), on compare les villes et on affiche tout dans un tableau de bord, avec en plus la météo en direct.

---

## Les outils et à quoi ils servent

On peut voir le projet comme une petite usine :

| Outil | Rôle dans l'usine | En vrai |
|---|---|---|
| **Docker** | le bâtiment | lance tous les programmes d'un coup, chacun dans sa boîte (conteneur) |
| **HDFS** | l'entrepôt | un disque partagé et distribué où on range tous les fichiers |
| **Spark** | les ouvriers | fait les calculs ; le *master* distribue le travail à 2 *workers* qui calculent en parallèle |
| **Kafka** | le tapis roulant | fait passer les données en temps réel d'un programme à l'autre |
| **Jupyter** | le bureau | c'est de là qu'on lance les scripts et le notebook |
| **Dashboard** | la vitrine | la page web qui montre les résultats |

Le sujet demande trois choses, et chacune correspond à un outil :
- les fichiers bruts, les CSV et les fichiers non texte doivent être dans un stockage distribué → **HDFS** ;
- les transformations et les calculs doivent se faire avec **Spark** ;
- les données en temps réel doivent passer par **Kafka**.

---

## D'où viennent les données

On prend 4 sources, toutes de la NOAA :

| Source | Ce qu'il y a dedans | Pourquoi on la prend |
|---|---|---|
| **GHCN-Daily** | température max, température min et pluie, jour par jour | c'est la plus complète (jusqu'à fin 2025) : elle sert pour la chaleur, le froid, la pluie et la sécheresse |
| **GSOD** | rafales de vent, plus des « cases à cocher » : orage, grêle, neige, brouillard… | c'est la seule qui dit s'il y a eu un orage ou de la grêle |
| **ISD-Lite** | la météo heure par heure, en fichiers compressés `.gz` | pour compter les heures au-dessus de 35 °C ; en plus, ce sont des archives, donc des données non texte |
| **METAR** | la météo des aéroports en direct (une mesure toutes les 30 min) | pour le temps réel |

On prend une station par ville, toujours la même pour toutes les sources : Paris-Orly, Rennes-Saint-Jacques, Toulouse-Blagnac et Montpellier-Fréjorgues (ce sont les aéroports).

---

## Le chemin des données, étape par étape

### Étape 1 : récupérer les données (`ingestion.py`)

Le script télécharge les fichiers sur le site de la NOAA et les met **directement dans HDFS**, sans les enregistrer sur le PC. Les fichiers ne sont pas modifiés : on les garde tels quels, comme demandé dans le sujet.

- Il range :
  - les CSV GHCN dans `/noaa/brut/ghcn/` ;
  - les CSV GSOD dans `/noaa/brut/gsod/2021/`, `/2022/`… ;
  - les archives `.gz` ISD-Lite dans `/noaa/brut/isd_lite/2021/`… ;
  - la notice PDF d'ISD-Lite dans `/noaa/brut/doc/`.
- Au total, ça fait environ 18 Mo.
- Si un fichier est déjà dans HDFS, le script ne le retélécharge pas.

### Étape 2 : nettoyer (`nettoyage.py`, avec Spark)

Les fichiers bruts ne sont pas pratiques à utiliser tels quels. Spark les remet au propre :

- **Il convertit les unités.**
  - GHCN donne les températures en dixièmes de degré : `223` veut dire 22,3 °C.
  - GSOD est en unités américaines : le vent en nœuds est converti en km/h (× 1,852).
- **Il remplace les valeurs « bidon » par des vides.** Par exemple, `999.9` veut dire « pas de mesure ».
- **Il décode les cases GSOD.** Le code `010010` veut dire : pas de brouillard, pluie, pas de neige, pas de grêle, orage, pas de tornade.
- **Il assemble GHCN et GSOD** pour avoir une seule ligne par ville et par jour.

Résultat : deux tableaux propres, au format parquet (un format rapide pour Spark).
- `/noaa/propre/journalier` : 7 304 lignes, c'est-à-dire 4 villes × 1 826 jours.
- `/noaa/propre/horaire` : environ 160 000 lignes.

### Étape 3 : trouver les catastrophes (`evenements.py`, avec Spark)

Pour chaque jour, on regarde si un phénomène dangereux a eu lieu :

| Phénomène | Quand on le compte |
|---|---|
| Canicule | la moyenne des 3 derniers jours dépasse le seuil Météo-France de la ville, pour la température max **et** pour la min |
| Fortes pluies | 40 mm ou plus dans la journée |
| Tempête | une rafale à 90 km/h ou plus |
| Grand froid | une température min de -5 °C ou moins |
| Orage, grêle, neige | la case est cochée dans GSOD |
| Sécheresse | 25 jours de suite ou plus avec moins de 1 mm de pluie |

Les seuils de canicule ne sont pas les mêmes partout, parce qu'il ne fait pas aussi chaud à Rennes qu'à Toulouse :

| Ville | Seuil max | Seuil min |
|---|---|---|
| Paris | 31 °C | 21 °C |
| Rennes | 34 °C | 20 °C |
| Toulouse | 36 °C | 21 °C |
| Montpellier | 35 °C | 22 °C |

Ensuite, **les jours qui se suivent forment un épisode**. Par exemple, une canicule du 20 au 25 août, c'est 1 épisode de 6 jours, et pas 6 événements séparés.

> **Comment on regroupe les jours qui se suivent ?** On numérote les jours de chaque phénomène (1, 2, 3…), puis on fait « date − numéro ». Tant que les jours se suivent, ce calcul donne toujours la même date ; dès qu'il y a un trou, le résultat change. Il suffit ensuite de regrouper par ce résultat.
>
> | date | numéro | date − numéro |
> |---|---|---|
> | 20 août | 1 | 19 août |
> | 21 août | 2 | 19 août |
> | 22 août | 3 | 19 août |
> | 30 août | 4 | 26 août ← nouvel épisode |

Pour chaque épisode, on garde la ville, le type, le début, la fin, la durée et l'intensité (température max, quantité de pluie, rafale la plus forte…).

### Étape 4 : calculer les réponses (`agregats.py`, avec Spark)

Spark calcule les tableaux qui répondent aux questions :

| Question | Résultat |
|---|---|
| Quelle ville est touchée par quoi ? | `bilan` |
| Est-ce que ça augmente d'une année à l'autre ? | `par_annee` |
| À quelle saison arrive chaque phénomène ? | `par_mois` |
| Quels sont les pires épisodes ? | `top_episodes` |
| Combien de jours à 35 °C, de nuits tropicales, de pluie par an ? | `climat_annuel` |
| Combien d'heures au-dessus de 35 °C ? | `horaire` |
| Combien de jours « à risque » par ville ? | `jours_risque` |

Chaque résultat est enregistré dans HDFS en **JSON**, pour le dashboard (`/noaa/resultats/dashboard/`), et en **CSV** (`/noaa/resultats/csv/`).

### Étape 5 : les graphiques (`graphes.ipynb`)

Le notebook lit les résultats avec Spark et dessine 5 graphiques, chacun avec une petite explication en dessous :
1. les jours de chaque phénomène par ville ;
2. les jours à 35 °C et les nuits tropicales, année par année ;
3. les saisons de chaque phénomène ;
4. la pluie jour par jour à Montpellier ;
5. les années sèches et les années humides.

Chaque graphique est aussi enregistré en image PNG dans HDFS (`/noaa/graphes/`).

### Étape 6 : le temps réel (Kafka et Spark Streaming)

C'est la partie « en direct » :

```
NOAA (METAR) ──> producteur_metar.py ──> Kafka "metar" ──> alertes_streaming.py ──> Kafka "alertes"
                                                                    │
                                                                    └──> HDFS /noaa/temps_reel/
```

1. **`producteur_metar.py`** demande toutes les 5 minutes la dernière météo des 4 aéroports à la NOAA. Il n'envoie dans le topic Kafka `metar` que les mesures qu'il n'a pas encore vues.
2. **`alertes_streaming.py`** est un programme Spark qui tourne en continu. Toutes les minutes, il lit les nouveaux messages dans Kafka et cherche des alertes :

   | Alerte | Niveau | Quand |
   |---|---|---|
   | Forte chaleur | orange | température au-dessus du seuil canicule de la ville |
   | Chaleur | jaune | 30 °C ou plus |
   | Grand froid | orange | -5 °C ou moins |
   | Tempête | orange | vent ou rafale à 90 km/h ou plus |
   | Vent fort | jaune | 60 km/h ou plus |
   | Orage | jaune | code `TS` dans le message METAR |
   | Grêle | orange | code `GR` ou `GS` dans le message METAR |
   | Fortes pluies | jaune | code `+RA` dans le message METAR |
   | Neige | jaune | code `SN` dans le message METAR |
   | Brouillard | jaune | code `FG` dans le message METAR |

3. Il écrit les alertes dans le topic Kafka `alertes` et dans HDFS. Il garde aussi toutes les observations dans HDFS.

Exemple réel détecté le 16/12/2026 : brouillard à Toulouse, dont le message METAR contenait `FG`.

### Étape 7 : le dashboard (`dashboard/app.py` + `index.html`)

C'est une page web sur **http://localhost:8050** :
- `app.py` lit les résultats dans HDFS et écoute Kafka pour avoir le temps réel ;
- `index.html` affiche tout avec des graphiques (Chart.js) et une carte (Leaflet).

On peut choisir une ville et une année en haut : tous les graphiques se mettent à jour. Le bloc « Temps réel » se rafraîchit toutes les minutes.

---

## Où est rangé quoi dans HDFS

```
/noaa
├── brut/            fichiers téléchargés, pas modifiés (CSV, .gz, PDF)
├── propre/          données nettoyées (parquet)
├── resultats/       épisodes, jours extrêmes, résultats en JSON et CSV
├── graphes/         images PNG des graphiques
└── temps_reel/      observations et alertes venues de Kafka
```

On peut tout voir dans le navigateur : http://localhost:9870 → *Utilities* → *Browse the file system*.

---

## Lancer le projet

```bash
docker compose up -d --build        # démarre tout (attendre environ 1 min)
docker exec -it noaa_jupyter bash
cd work

python ingestion.py                 # 1. NOAA -> HDFS
spark-submit nettoyage.py           # 2. nettoyage
spark-submit evenements.py          # 3. catastrophes
spark-submit agregats.py            # 4. réponses

nohup python temps_reel/producteur_metar.py > logs/producteur.log 2>&1 &
nohup spark-submit temps_reel/alertes_streaming.py > logs/streaming.log 2>&1 &
nohup python dashboard/app.py > logs/dashboard.log 2>&1 &
```

Pour tout arrêter : `docker compose down`.

---

## Ce qu'on a trouvé

- Les **orages** sont le phénomène dangereux le plus fréquent dans les 4 villes.
- **Montpellier** est la ville des extrêmes méditerranéens :
  - 3 jours avec plus de 100 mm de pluie (110,8 mm le 06/09/2022) ;
  - 479 jours de sécheresse.
- **Toulouse** a le plus de jours de canicule. Le record de la période y est de 42,4 °C, le 23/08/2023.
- **2022 et 2025** sont les années avec le plus de jours à 35 °C. Même Rennes atteint 40,5 °C le 18/07/2022.
- La **tempête Ciarán** se voit à Rennes le 02/11/2023 (rafale de 100 km/h).
- **2022** est une année sèche dans les 4 villes.

---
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
## Les limites (à dire à l'oral)

- **2025 incomplet pour une partie des données.** GSOD et ISD-Lite s'arrêtent au 24/08/2025 chez la NOAA. Pour 2025, les orages, la grêle, la neige et les tempêtes sont donc sous-estimés. La température et la pluie, elles, sont complètes.
- **Paris = Orly.** La station de Paris-Montsouris (en pleine ville) s'arrête début 2025, donc on prend Orly. Mais Orly est en banlieue et ses nuits sont plus fraîches : avec les seuils officiels (calés sur Montsouris), Orly n'a aucune canicule. Paris a pourtant eu 40,3 °C le 19/07/2022.
- **Les rafales ne sont pas notées tous les jours dans GSOD.** Elles le sont seulement quand il y a du vent fort, donc environ 300 jours sur 1 826 par ville.
- **On ne voit pas tout.** Les inondations de rivières (crues) ou les feux de forêt ne se voient pas directement dans les données d'une station météo. On voit seulement la pluie ou la chaleur qui peuvent les provoquer.

---

## Questions qu'on peut vous poser

**Pourquoi HDFS et pas juste le disque ?**
Parce que HDFS est un stockage distribué : les fichiers peuvent être découpés et copiés sur plusieurs machines, et les workers Spark lisent directement dedans. C'est aussi ce que demande le sujet.

**Où est le calcul distribué ?**
Le master Spark envoie le travail à 2 workers (2 cœurs chacun). On le voit sur http://localhost:8080 pendant qu'un script tourne.

**Pourquoi Kafka pour le temps réel ?**
Kafka garde les messages dans des topics. Le producteur et Spark n'ont pas besoin de tourner en même temps : si Spark s'arrête, il reprend là où il en était grâce au *checkpoint*.

**Pourquoi la moyenne sur 3 jours pour la canicule ?**
C'est la définition de Météo-France. Une seule journée chaude ne fait pas une canicule : il faut que la chaleur dure, et que les nuits restent chaudes aussi.

**Pourquoi le format parquet ?**
Il est compressé, rangé par colonnes et garde les types (date, nombre…). Spark le lit beaucoup plus vite qu'un CSV.
