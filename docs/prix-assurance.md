# Partie prix immobiliers et primes d'assurance

Prix au m² et prime d'assurance habitation **estimée**, par ville et par année (2021-2025), et par mois (juillet 2021 - juin 2026), pour les 4 villes de la partie météo : Paris, Toulouse, Rennes, Montpellier. Le périmètre se règle dans data/ref/villes.csv.

## Architecture

Cette partie réutilise l'infrastructure du projet (HDFS, Spark master + 2 workers, Kafka, Jupyter de `docker-compose.yml`). Elle n'y ajoute que [docker-compose.override.yml](../docker-compose.override.yml), que Docker Compose fusionne automatiquement.

```text
data.gouv.fr ──(scripts/init.sh, conteneur "init")──> volume adrai_raw_data ──(WebHDFS)──> HDFS /data/raw
                                                                                              │
                              Spark (src/prix, src/assurance), lancé depuis jupyter <─────────┘
                                                  │
                             HDFS /data/processed (Parquet)  +  data/processed/ (CSV)
```

## Lancer

```bash
docker compose up -d --build   # même commande que la partie météo ; "init" charge les données
docker compose logs -f init    # suivre le téléchargement (≈ 540 Mo compressés, ≈ 4-5 Go décompressés)
sh scripts/run_jobs.sh         # prix au m² + primes estimées
```

## Fichiers

```text
docker-compose.override.yml      service init + montage de src/ dans les conteneurs Spark
scripts/init.sh                  téléchargement DVF 2021-2025 + Terralyse -> volume -> HDFS
scripts/run_jobs.sh              lance les deux jobs Spark
src/prix/dvf_prix_communes.py    Spark : médiane €/m² par commune/arrondissement et par ville, contrôle Terralyse
src/assurance/prime_estimee.py   Spark : prime estimée par ville et année, croisée avec les prix
data/ref/                        tables saisies à la main, sources dans data/ref/SOURCES.md
```

## Sorties

| Table (HDFS `/data/processed/`) | Clé | Contenu |
|---|---|---|
| `prix_m2_commune_annee` | code INSEE × année (arrondissements à Paris) | médianes €/m² (tout, appartements, maisons, neuf), nombres de ventes |
| `prix_m2_ville_annee` | code de la ville entière (75056 pour Paris) × année | idem, à l'échelle de la ville : clé de jointure avec CatNat/météo |
| `controle_terralyse` | code INSEE × année | écart entre notre médiane et celle de Terralyse (écart moyen 0,64 %, max 2 % sur les 4 villes) |
| `prix_mensuel_commune` | ville entière et arrondissements × mois | Statistiques DVF d'Etalab : ventes, médiane et moyenne €/m², juillet 2021 - juin 2026 |
| `prix_mensuel_section` | section cadastrale × mois | idem, à l'échelle du sous-quartier (pour croiser plus tard avec des zonages de risque) |
| `prix_assurance_ville_annee` | ville × année | prix, indice national des primes, prime estimée, évolutions depuis 2021 |

## Méthode prix

Une vente = un acte DVF ; on garde les actes portant sur un seul logement (maison ou appartement, dépendances admises), surface 20-500 m², prix 1 000-50 000 €/m². Le neuf (VEFA) est compté à part. Médiane exacte, laissée vide sous 5 ventes. Même méthode que Terralyse, ce qui permet de contrôler nos chiffres.

## Prime d'assurance : une estimation

Il n'existe pas de série ouverte de prime par ville. La prime est **estimée** :
`prime_estimee(ville, année) = prime_moyenne_ville(2025) × indice_national(année) / indice_national(2025)`.
Toutes les lignes portent `est_estimation = true`. Sources et limites : [data/ref/SOURCES.md](../data/ref/SOURCES.md).

## Sources

- DVF géolocalisées (DGFiP / Etalab, Licence Ouverte 2.0)
- Etalab, [Statistiques DVF](https://www.data.gouv.fr/datasets/statistiques-dvf) (séries mensuelles ; méthode un peu différente : neuf et adjudications inclus, pas de filtre des extrêmes)
- Terralyse, prix immobilier par commune (« Source : Terralyse »)
- Le Comparateur Assurance : baromètre habitation juillet 2026 et prix par ville
