# Prix immobiliers : méthode et contrôles

> Ce document décrit le calcul des prix (DVF, DVF+, Statistiques DVF), base de l'application Bien Placé.
> La prime d'assurance estimée et le croisement météo ont été abandonnés (pas de prime publiée par commune,
> pas de lien solide météo-prix) ; leurs jobs restent dans `src/assurance`, `src/croisement`, `src/graphes`,
> hors de la chaîne par défaut. Vue d'ensemble actuelle : [ou-acheter.md](ou-acheter.md).

Prix au m² et prime d'assurance habitation **estimée**, par ville et par année (2014 - 1er semestre 2026), et par mois (juillet 2021 - juin 2026), pour les 4 villes de la partie météo : Paris, Toulouse, Rennes, Montpellier. Le périmètre se règle dans data/ref/villes.csv.

## Architecture

Cette partie réutilise l'infrastructure du projet (HDFS, Spark master + 2 workers, Kafka, Jupyter de `docker-compose.yml`). Elle n'y ajoute que [docker-compose.override.yml](../docker-compose.override.yml), que Docker Compose fusionne automatiquement.

```text
data.gouv.fr + Box Cerema ──(scripts/init.sh, conteneur "init")──> volume adrai_raw_data ──(WebHDFS)──> HDFS /data/raw
                                                                    (CSV extraits des zips) HDFS /data/staging
                                                                                              │
                              Spark (src/<dataset>/), lancé depuis jupyter       <─────────┘
                                                  │
                             HDFS /data/processed/<dataset>/ (Parquet) + data/processed/<dataset>/ (CSV)
```

## Lancer

```bash
docker compose up -d --build   # même commande que la partie météo ; "init" charge les données
docker compose logs -f init    # suivre le téléchargement (≈ 1,3 Go) ; HDFS : ≈ 1,2 Go bruts + 2,6 Go extraits
sh scripts/run_jobs.sh         # jobs Spark, graphiques, contrôle qualité, puis dashboard (≈ 4 min 30)
sh scripts/run_jobs.sh dvfplus # un seul job : referentiel | dvf | stats | dvfplus | assurance | croisement | graphes | qualite | dashboard
# dashboard global : http://localhost:8051 (?ville=Paris pour l'ouvrir sur une ville)
```

## Modes test et prod

`ADRAI_MODE` dans `.env` (lu par `docker compose` et par `scripts/run_jobs.sh`, une variable d'environnement a priorité) :

- `test` : périmètre = `data/ref/villes.csv`, DVF+ des régions R011, R053, R076 ; résultats dans `/data/processed/`.
- `prod` : périmètre = toutes les communes (`referentiel/communes`, tiré des contours IGN/Etalab), DVF+ des 17 régions ;
  résultats dans `/data/processed/france/`. Les tables de plus de 500 000 lignes ne sont pas copiées en CSV local.

Dans les deux modes, `croisement` et `graphes` ne portent que sur les villes de `data/ref/villes.csv` (météo disponible).
Contrôle qualité en prod : en plus des 4 villes, chaque département couvert par DVF (hors Alsace-Moselle et Mayotte)
doit avoir un prix pour 2014-2025.

## Fichiers

```text
docker-compose.override.yml      service init + montage de src/ dans les conteneurs Spark + port 8051 du dashboard
scripts/init.sh                  téléchargement DVF, DVF+, Statistiques DVF, Terralyse, contours (API Géo) -> volume -> HDFS
scripts/run_jobs.sh              lance les jobs Spark puis le contrôle qualité ; s'arrête à la première erreur
src/commun.py                    configuration (variables d'environnement), chemins HDFS, lecture / écriture
src/prix/methode.py              méthode de calcul du prix au m² (seuils, agrégation), commune à DVF et DVF+
src/dvf/dvf_prix_communes.py     Spark : médiane €/m² 2021-2025 depuis DVF Etalab brut, contrôle Terralyse
src/stats_dvf/stats_dvf_mensuel.py  Spark : séries mensuelles Etalab (ville, arrondissement, section cadastrale)
src/dvfplus/dvfplus_prix_communes.py  Spark : médiane €/m² 2014-2026 depuis DVF+ (Cerema), contrôle DVF Etalab
src/assurance/prime_estimee.py   Spark : prime estimée par ville et année, croisée avec les prix
src/croisement/meteo_prix.py     Spark : croisement avec la partie météo (corrélations, prix avant/après épisode)
src/graphes/graphes_prix.py      graphiques PNG (data/processed/graphes/ et HDFS) ; lecture dans docs/croisement.md
src/controle/qualite.py          Spark : contrôle qualité des résultats (échoue si une règle n'est pas respectée)
src/referentiel/communes_contours.py  Spark : communes, départements et contours (périmètre prod, carte)
src/dashboard/app.py, index.html dashboard global : lit les Parquet de /data/processed et les contours dans HDFS (WebHDFS)
data/ref/villes.csv              périmètre (codes INSEE), commun à tous les datasets
data/ref/assurance/              tables assurance saisies à la main, sources dans data/ref/assurance/SOURCES.md
```

## Sorties

| Table (HDFS `/data/processed/<dataset>/<table>`) | Clé | Contenu |
|---|---|---|
| `dvf/prix_m2_commune_annee` | code INSEE × année (arrondissements à Paris) | médianes €/m² (tout, appartements, maisons, neuf), nombres de ventes |
| `dvf/prix_m2_ville_annee` | code de la ville entière (75056 pour Paris) × année | idem, à l'échelle de la ville : clé de jointure avec CatNat/météo |
| `dvf/controle_terralyse` | code INSEE × année | écart entre notre médiane et celle de Terralyse (écart moyen 0,64 %, max 2 % sur les 4 villes) |
| `stats_dvf/prix_mensuel_commune` | ville entière et arrondissements × mois | Statistiques DVF d'Etalab : ventes, médiane et moyenne €/m², juillet 2021 - juin 2026 |
| `stats_dvf/prix_mensuel_section` | section cadastrale × mois | idem, à l'échelle du sous-quartier (pour croiser plus tard avec des zonages de risque) |
| `dvfplus/prix_m2_commune_annee` | code INSEE × année, **2014 - 2026** | même calcul depuis DVF+ (2026 = 1er semestre) |
| `dvfplus/prix_m2_ville_annee` | ville entière × année, 2014 - 2026 | idem, à l'échelle de la ville |
| `dvfplus/controle` | code INSEE × année | écart DVF+ / DVF Etalab (0,07 % en moyenne sur 2021-2025) et DVF+ / Terralyse |
| `dvfplus/ventes` | une ligne par vente | prix, surface, type, coordonnées Lambert 93 : **HDFS seulement**, données individuelles jamais exportées |
| `assurance/prix_assurance_ville_annee` | ville × année, 2019 - 2026 | prix (DVF+), indice national des primes, prime estimée, évolutions depuis 2019 (base de l'indice) |

## Contrôle qualité

`src/controle/qualite.py` tourne en dernier et fait échouer `run_jobs.sh` si une règle n'est pas respectée :
tables non vides, clés uniques, prix pour chaque ville de 2014 à 2025, médianes dans les bornes de la méthode,
écart moyen < 2 % avec Terralyse et < 1 % entre DVF+ et DVF Etalab, prime toujours marquée comme estimation.

## Conventions

- **Chemins HDFS** sous `/data` (la partie météo utilise `/noaa`) : `raw` = fichiers tels que téléchargés,
  `staging` = fichiers extraits des archives, `ref` = tables saisies à la main, `processed` = résultats Parquet.
  **Un sous-dossier par dataset** partout (`dvf`, `dvfplus`, `stats_dvf`, `terralyse`, `assurance`), dans `src/`,
  dans HDFS et dans `data/processed/`. Les fichiers de la partie météo sont dans `work/` (doc : `work/README.md`).
- **Clés** : `code_insee` (5 caractères, lu en texte) et `annee` ; `code_commune_ville` (75056 pour Paris) et
  le nom `ville` (identique à `work/config.py`) pour joindre avec la météo.
- **Configuration** : variables d'environnement lues dans `src/commun.py` (`HDFS_URL`, `ADRAI_LOCAL_OUT`) ;
  seuils de la méthode prix dans `src/prix/methode.py`, nulle part ailleurs.
- **Ajouter une ville** : une ligne par code INSEE dans `data/ref/villes.csv`, sa prime dans
  `data/ref/assurance/prix_villes.csv`, et la région DVF+ correspondante dans `DVFPLUS_FILES` (`scripts/init.sh`).
- **Données individuelles** (une ligne par vente) : HDFS seulement (`ecrire(..., csv_local=False)`), jamais publiées.
- **Fins de ligne** : LF partout (`.gitattributes`), les scripts tournent dans des conteneurs Linux.

## Méthode prix

Une vente = un acte DVF ; on garde les actes portant sur un seul logement (maison ou appartement, dépendances admises), surface 20-500 m², prix 1 000-50 000 €/m². Le neuf (VEFA) est compté à part. Médiane exacte, laissée vide sous 5 ventes. Même méthode que Terralyse, ce qui permet de contrôler nos chiffres. Code : `src/prix/methode.py`.

## Prime d'assurance : une estimation (abandonnée)

Il n'existe pas de série ouverte de prime par ville. La prime est **estimée** :
`prime_estimee(ville, année) = prime_moyenne_ville(2025) × indice_national(année) / indice_national(2025)`.
Toutes les lignes portent `est_estimation = true`. Sources et limites : [data/ref/assurance/SOURCES.md](../data/ref/assurance/SOURCES.md).

## Sources

- DVF géolocalisées (DGFiP / Etalab, Licence Ouverte 2.0)
- Etalab, [Statistiques DVF](https://www.data.gouv.fr/datasets/statistiques-dvf) (séries mensuelles ; méthode un peu différente : neuf et adjudications inclus, pas de filtre des extrêmes)
- Cerema, [DVF+ open-data](https://www.data.gouv.fr/datasets/dvf-open-data), édition octobre 2026, régions Île-de-France, Bretagne, Occitanie ([espace Box](https://cerema.app.box.com/v/dvfplus-opendata) ; identifiants des fichiers à mettre à jour dans init.sh à chaque édition)
- Terralyse, prix immobilier par commune (« Source : Terralyse »)
- Le Comparateur Assurance : baromètre habitation juillet 2026 et prix par ville
