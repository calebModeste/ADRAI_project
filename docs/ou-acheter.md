# Bien Placé : où acheter en France ? Méthode, sources et limites

**Bien Placé** est l'application du projet (<http://localhost:8051>) : on cherche une commune, on obtient sa fiche en
quatre blocs avec, pour chaque indicateur, sa position parmi toutes les communes de France (« plus cher que 82 % des
communes ») et des points d'attention et points forts tirés de ces positions, sans note globale. Un comparateur met
jusqu'à 3 communes côte à côte. Le tableau de bord détaillé (<http://localhost:8051/tableau-de-bord>) garde la carte,
les séries et les contrôles de qualité.

Pour chaque commune, le projet réunit ce qu'un acheteur (pour y vivre ou pour louer) doit savoir avant d'acheter :

| Bloc | Question | Indicateurs |
| --- | --- | --- |
| Prix | Combien coûte le m², et est-ce rentable de louer ? | prix médian, évolution depuis 2019, ventes pour 1 000 habitants, loyer d'annonce, rendement brut |
| Coût de détention | Que coûte le bien une fois acheté ? | taux de taxe foncière et sa hausse depuis 2021, taxe ordures ménagères, part de passoires thermiques (DPE F-G), coût d'énergie médian |
| Dynamique | La commune attire-t-elle ? | évolution de la population, logements vacants, résidences secondaires, logements commencés pour 1 000 habitants |
| Risques | Le bien est-il exposé ? | arrêtés de catastrophe naturelle, part des ventes sur sol argileux, niveau des cours d'eau en temps réel |

L'assurance (prime par commune) et la météo ont été écartées : pas de prime publiée par commune, et pas de lien
solide entre météo et prix sur 4 villes (voir [croisement.md](croisement.md)). Le risque physique est mesuré
directement par les arrêtés Cat Nat et la carte des argiles. Le modèle de score viendra dans un second temps, à partir
de la table de synthèse.

## Chaîne de traitement

```text
init (conteneur alpine)                    Spark (batch, cluster)                         Bien Placé :8051
  téléchargement -> volume adrai_raw_data    dvfplus      prix, ventes géolocalisées           fiche commune
  -> HDFS /data/raw, /data/staging           dpe          étiquettes par commune               carte (10 indicateurs)
                                             fiscalite    taux de taxe foncière                graphiques
                                             loyers       loyers d'annonce
                                             demographie  population, construction
                                             risques      Cat Nat, argiles × ventes
                                             synthese     une ligne par commune               (+ tableau de bord)
Hub'Eau --(producteur_hubeau.py)--> Kafka "hubeau_hauteurs" --> Spark Structured Streaming --> crues_stations
```

`sh scripts/run_jobs.sh` lance la chaîne. Les résultats sont dans HDFS `/data/processed/<dataset>/` (Parquet),
avec une copie CSV dans `data/processed/<dataset>/`. En mode prod (`ADRAI_MODE=prod`), ils sont sous `france/`.

## Sources

| Donnée | Producteur | Lien | Format, volume |
| --- | --- | --- | --- |
| Ventes immobilières DVF+ 2014-2025 | Cerema | <https://cerema.app.box.com/v/dvfplus-opendata> | CSV zippés par région |
| DPE des logements existants (depuis juillet 2021) | ADEME | <https://data.ademe.fr/datasets/dpe03existant> | API paginée, ≈ 16 millions de DPE en France |
| Fiscalité locale des particuliers 2021-2025 | DGFiP | <https://data.economie.gouv.fr/explore/dataset/fiscalite-locale-des-particuliers/> | CSV |
| Carte des loyers 2022-2025 | ANIL / DHUP | <https://www.data.gouv.fr/fr/datasets/carte-des-loyers-indicateurs-de-loyers-dannonce-par-commune-en-2025/> | CSV, un fichier par année et type |
| Séries historiques du recensement | INSEE | <https://www.insee.fr/fr/statistiques/8582555> | CSV zippé |
| Logements autorisés et commencés par commune (Sitadel) | SDES | <https://www.statistiques.developpement-durable.gouv.fr/> (catalogue DiDo) | CSV mensuel, plus de 500 Mo |
| Arrêtés de catastrophe naturelle (GASPAR) | Ministère de la Transition écologique | <https://www.data.gouv.fr/fr/datasets/arretes-de-catastrophe-naturelle-par-commune/> | CSV |
| Aléa retrait-gonflement des argiles 2025 | BRGM / Géorisques | <https://files.georisques.fr/argiles/2025/> | shapefile par département |
| Hauteur des cours d'eau en temps réel | SCHAPI / Vigicrues via Hub'Eau | <https://hubeau.eaufrance.fr/page/api-hydrometrie> | API JSON, mesures toutes les 5 à 60 min |
| Contours des communes | IGN / Etalab (API Géo) | <https://geo.api.gouv.fr/> | GeoJSON |

Sources signalées par l'enseignant et non retenues : les indicateurs de sinistralité de l'ONRN
(<https://www.georisques.gouv.fr/observatoire-national-des-risques-naturels>) et la CCR (<https://www.ccr.fr/>)
sont agrégés sur des périodes longues et des mailles qui ne se croisent pas proprement avec les ventes. Les arrêtés
GASPAR, la base qui déclenche l'indemnisation Cat Nat, donnent la même information par commune et par année.

En mode test, les données lourdes (DPE, argiles) ne sont téléchargées que pour les départements des 4 villes
(31, 34, 35, 75). En mode prod, tous les départements.

## Méthodes

**Prix.** Médiane du prix au m² des ventes de logements DVF+ (méthode dans [prix-assurance.md](prix-assurance.md)),
au moins 5 ventes. Paris, Lyon et Marseille sont calculées à la fois par arrondissement et pour la ville entière.

**Rendement brut** = loyer d'annonce au m² × 12 / prix médian au m², même type de bien (appartement ou maison), 2025.
C'est un rendement **brut** sur loyer **d'annonce** : avant charges non récupérables, taxe foncière, vacance et
frais d'achat. Il sert à comparer les communes, pas à prévoir un rendement réel. Pour Paris, Lyon et Marseille entières,
le loyer est la moyenne simple des arrondissements.

**Taxe foncière.** Taux global sur les propriétés bâties (commune + intercommunalité + taxes annexes) voté pour
l'année. Le montant payé est ce taux appliqué à la moitié de la valeur locative cadastrale, que les données ouvertes ne
donnent pas : le dashboard compare des taux, il n'affiche pas de montant en euros. Les arrondissements reprennent le
taux de leur ville.

**DPE.** DPE de logements existants (maisons et appartements) établis depuis le 1er juillet 2021 (nouvelle méthode),
un DPE compté une fois. Part de F-G (passoires thermiques) affichée à partir de 20 DPE dans la commune. Ces logements
ne peuvent plus être loués : G depuis le 1er janvier 2025, F à partir de 2028 (loi Climat et résilience). Les DPE sont
faits à la vente ou à la location : ils représentent le parc qui change de main, pas tout le parc.

**Population et construction.** Évolution annuelle moyenne de la population entre les recensements 2016 et 2022.
Logements commencés par an (moyenne 2020-2024, Sitadel) pour 1 000 habitants. Le recensement publie Paris, Lyon et
Marseille à la fois en ville entière et par arrondissement : seuls les arrondissements sont gardés, puis sommés,
pour ne pas compter deux fois.

**Arrêtés Cat Nat.** Arrêtés de reconnaissance de l'état de catastrophe naturelle depuis 1982, regroupés en
inondation (crues, ruissellement, coulées de boue, submersion), sécheresse (retrait-gonflement des argiles),
mouvement de terrain, et autre. Les arrondissements reprennent les arrêtés de leur ville.

**Argiles.** La carte d'aléa du BRGM (polygones, 4 niveaux) est rastérisée en carrés de 100 m dans le conteneur init
(GDAL, Lambert 93). Spark rattache chaque vente géolocalisée de DVF+ à son carré par une jointure sur
`(floor(x / 100), floor(y / 100))`, sans bibliothèque SIG. On compte la part des ventes, et des maisons, situées en aléa
moyen ou fort. Une vente hors de la carte compte comme aléa nul (le BRGM ne cartographie que les zones argileuses).
Pas de carte pour Paris : aléa nul.

**Crues en temps réel.** `producteur_hubeau.py` interroge Hub'Eau toutes les 10 minutes pour les stations en
service du périmètre et publie chaque nouvelle hauteur dans Kafka. `crues_streaming.py` (Spark Structured
Streaming, micro-lots de 2 minutes, reprise sur incident dans HDFS) ajoute les mesures à un historique Parquet et
recalcule pour chaque station la dernière hauteur, la variation sur 6 h et le maximum sur 24 h. Tendance : « montée
rapide » à +50 cm en 6 h, « en hausse » à +20 cm. **Ces seuils sont les nôtres : ce n'est pas la vigilance
officielle**, publiée par Vigicrues (<https://www.vigicrues.gouv.fr>).

**Synthèse.** `synthese/communes` réunit une ligne par commune (et par ville entière pour Paris, Lyon, Marseille).
`synthese/departements` et `synthese/france` donnent la médiane des communes : une petite commune pèse autant
qu'une grande. Ces médianes disent où se situe une commune parmi ses voisines, ce ne sont pas des moyennes pondérées.

## Mode test et mode prod : ce qui s'affiche

| | test | prod |
| --- | --- | --- |
| Recherche et fiches Bien Placé | communes des départements 31, 34, 35, 75 | toutes les communes de France, arrondissements de Paris, Lyon, Marseille compris |
| Positions (« plus cher que x % ») | parmi les communes du périmètre test (bandeau d'avertissement sur la fiche) | parmi toutes les communes de France, et du département |
| Accueil du tableau de bord | les 4 villes de [villes.csv](../data/ref/villes.csv) | les 8 villes les plus peuplées : Paris, Marseille, Lyon, Toulouse, Nice, Nantes, Montpellier, Strasbourg |
| Carte | les 4 villes, puis leurs communes | départements, puis communes de chaque département |
| Crues | stations des 4 départements | toutes les stations ; le tableau d'accueil montre les 20 plus fortes hausses |

Pourquoi 8 villes à l'accueil du tableau de bord : au-delà, les courbes d'un même graphique ne se distinguent plus par
la couleur (palette de 8 couleurs vérifiée pour les daltoniens). Toute autre commune s'ouvre par la recherche ou la carte.

## Fiche Bien Placé : positions et constats

**Position.** Pour chaque indicateur, part des communes de France (et du département) dont la valeur est plus basse,
calculée sur `synthese/communes` (communes seules, sans les villes entières de Paris, Lyon, Marseille). Le repère gris
de la jauge est la médiane. En mode test, les positions ne portent que sur les communes du périmètre test.

**Constats** (règles fixes, toujours accompagnées du chiffre ; pas de note globale) :

| Point d'attention | Règle |
| --- | --- |
| Passoires thermiques | part F-G dans le quart supérieur des communes |
| Taxe foncière élevée | taux dans le quart supérieur |
| Taxe foncière en hausse | + 3 points ou plus depuis 2021 |
| Inondations | 2 arrêtés inondation ou plus depuis 2015 |
| Argiles | au moins 50 % des maisons vendues en aléa moyen ou fort (sinon : 2 arrêtés sécheresse ou plus depuis 2015) |
| Population en baisse | − 0,3 %/an ou moins entre 2016 et 2022 |
| Vacance | part de logements vacants dans le quart supérieur |
| Prix en baisse | − 5 % ou plus depuis 2019 |
| Cours d'eau | une station de la commune « en hausse » ou « montée rapide » en ce moment |

| Point fort | Règle |
| --- | --- |
| Rendement | rendement brut appartement dans le quart supérieur |
| Population en croissance | + 0,5 %/an ou plus, et au-dessus de 60 % des communes |
| Peu de passoires | part F-G dans le quart inférieur |
| Taxe foncière basse | taux dans le quart inférieur |
| Pas de catastrophe récente | aucun arrêté Cat Nat depuis 2015 |
| Hors argiles | moins de 5 % des ventes en aléa moyen ou fort |
| Construction | logements commencés pour 1 000 habitants dans le quart supérieur |

## Limites

- Loyers d'annonce estimés par l'ANIL : dans les petites communes, le loyer vient d'un modèle calculé sur une maille
  plus large (colonne `loyer_niveau_calcul`).
- Taux de taxe foncière sans base : deux communes au même taux peuvent avoir des montants très différents.
- DPE : biais de sélection (logements vendus ou loués depuis 2021).
- Argiles : seules les ventes géolocalisées comptent ; en mode test, DVF+ ne couvre que les 4 villes.
- Arrêtés Cat Nat : un arrêté reconnaît un événement, il ne mesure ni son coût ni le nombre de biens touchés.
- Crues : tendance calculée sur des hauteurs brutes, sans les seuils propres à chaque station.
- Aucune vente individuelle n'est publiée : seuls des agrégats sortent de HDFS.
