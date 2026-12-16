# Croisement météo × prix immobiliers × prime d'assurance

Paris, Toulouse, Rennes, Montpellier, 2019-2025. Code : `src/croisement/meteo_prix.py` (Spark) et
`src/graphes/graphes_prix.py`. Lancement : `sh scripts/run_jobs.sh croisement graphes`, après le pipeline météo de `work/`.

## Graphiques

Dans `data/processed/graphes/` et dans HDFS `/data/processed/graphes/`.

| Fichier | Question |
| --- | --- |
| `1_prix_vs_prime_base100.png` | La prime d'assurance augmente-t-elle plus vite que le prix des logements ? |
| `2_prix_m2_2014_2025.png` | Comment le prix au m² a-t-il évolué sur 12 ans dans chaque ville ? |
| `3_prix_mensuel_episodes_meteo.png` | Les épisodes météo laissent-ils une trace sur les prix mois par mois ? |
| `4_correlations_meteo_prix.png` | Y a-t-il un lien mesurable entre épisodes météo et évolution des prix ? |

## Lecture des résultats

1. **La prime augmente plus vite que le prix.** De 2019 à 2025, l'indice national de la prime habitation passe de 100 à 137 (+37 %). Sur la même période, le prix au m² baisse de 4 % à Paris et augmente de 13 % à Toulouse, 21 % à Montpellier et 28 % à Rennes. Attention : c'est l'indice **national** qui est appliqué aux quatre villes, ce n'est pas une prime observée localement.
2. **Les prix ont culminé entre 2021 et 2023, puis reculé dans les quatre villes.** En 2025, Paris est 10 % sous son pic de 2021, les trois autres villes entre 1,6 % (Montpellier) et 3,8 % (Rennes) sous le leur. Ce recul coïncide avec la remontée des taux de crédit de 2022-2023, que nos données ne mesurent pas : c'est une explication probable, pas un résultat de l'analyse.
3. **Aucun lien solide entre épisodes météo et prix d'une année sur l'autre.** Sur 10 corrélations calculées, 8 restent entre −0,33 et +0,25. Deux dépassent 0,5 : les fortes pluies (+0,55) et la sécheresse (−0,63), avec l'évolution du prix de l'année suivante. Avec 16 observations (4 villes × 4 ans) et 10 tests, une ou deux valeurs de ce niveau peuvent apparaître par hasard. Le signe positif des fortes pluies, contraire à l'intuition, va dans ce sens.
4. **Pas d'effet visible dans les 3 mois qui suivent un épisode.** Comparé au même mois des autres années, le prix évolue de +0,8 point après une canicule, −0,1 après de fortes pluies et −0,5 après une tempête. Ces écarts sont plus petits que leur dispersion (environ 1,5 à 1,7 point d'écart-type).
5. **La sécheresse est la seule piste cohérente avec le sujet.** Un prix qui progresse moins l'année qui suit une sécheresse est ce qu'on attend si le retrait-gonflement des argiles fissure les maisons. Mais un seul résultat sur 16 observations ne prouve rien. Pour le vérifier, il faut l'exposition des sols aux argiles et les arrêtés de catastrophe naturelle « sécheresse ».
6. **Une corrélation ne dit rien de la causalité.** Et l'échelle de la ville noie les effets locaux : une inondation touche un quartier, pas une ville entière. L'étape suivante est de travailler à la vente près, en croisant les ventes géolocalisées de DVF+ avec des zonages de risque.

## Limites

- 4 villes, 2021-2025 : au plus 20 observations par ville et par an.
- Une seule station météo par ville, en aéroport : Orly pour Paris.
- Les données NOAA d'orage, grêle, neige et tempête s'arrêtent au 24/08/2025, donc 2025 est incomplet pour ces phénomènes.
- La prime est une estimation (indice national × prime de la ville), et Montpellier n'a pas de prime relevée.
- Les séries mensuelles (Statistiques DVF d'Etalab) incluent le neuf, à la différence des séries annuelles (DVF+).
