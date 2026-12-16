# Brief projet : risque assurantiel d'un bien immobilier (France)

> À lire en entier avant de travailler. Date du brief : 16/12/2026. Rédigé en français ; réponds en français.

## 1. Contexte
Projet de groupe étudiant (bac+5, développement / data). Sujet imposé :
**« Sols, météo et hausse des primes : outil d'aide à la décision pour évaluer le risque assurantiel d'un bien immobilier »**.

Accroche de la présentation (format question) :
> « Votre futur terrain est-il assurément rentable ? Anticiper les aléas climatiques et l'évolution des assurances avant d'acheter. »

## 2. Périmètre actuel (décidé avec l'utilisateur)
Pour l'instant, on se limite à **relier trois axes, par ville/commune, en France uniquement** :
1. **Météo / catastrophes naturelles** (arrêtés CatNat, sécheresse-argile, inondation)
2. **Évolution des prix immobiliers**
3. **Évolution des primes d'assurance habitation**

Hors périmètre pour le moment : outil final d'aide à la décision, interface, scoring d'un bien précis, autres pays.

## 3. Constat clé (à ne pas oublier)
**Il n'existe pas de série ouverte de prime d'assurance habitation par ville/commune.** Les primes ne sont publiées que :
- en **national** (séries dans le temps),
- en **département ou quelques villes** (études de comparateurs, instantanés, non comparables entre elles).

Donc la prime par ville est une **estimation modélisée** : `prime_estimée(ville, année) = indice_national(année) × coefficient_départemental`. Il faut toujours l'indiquer comme telle dans les résultats et la présentation.

## 4. Jeux de données identifiés

### Catastrophes naturelles / sols / climat (par commune)
| Donnée | Contenu | Lien |
|---|---|---|
| Arrêtés CatNat par commune (GASPAR) | 260 601 lignes, 1 arrêté par commune, depuis 1982, avec aléa, dates, département, EPCI | https://www.data.gouv.fr/datasets/arretes-de-catastrophe-naturelle-par-commune |
| Exposition retrait-gonflement des argiles (BRGM/Géorisques) | Zonage faible / moyen / fort ; nouveau zonage 2026 | https://services.arcgis.com/d3voDfTFbHOCRwVR/ArcGIS/rest/services/G%c3%a9orisques_Exposition_retrait_gonflement_des_argiles/FeatureServer/layers |
| API Géorisques | PPR, TRI inondation, CatNat par territoire | https://www.data.gouv.fr/dataservices/api-georisques (doc : https://www.georisques.gouv.fr/doc-api) |
| Météo-France, climatologiques quotidiennes | Mesures par station, par département, csv.gz | https://www.data.gouv.fr/datasets/donnees-climatologiques-de-base-quotidiennes |
| DRIAS | Projections climatiques futures (compte gratuit) | http://www.drias-climat.fr/ |
| Indicateurs CatNat croisés avec les prix (« Le prix du m² ») | Communes reconnues en CatNat sécheresse/inondation | https://www.data.gouv.fr/organizations/le-prix-du-m2/presentation |

### Prix immobiliers
| Donnée | Contenu | Lien |
|---|---|---|
| **Prix immobilier par commune 2014-2025 (DVF, millésime 2026)** : à privilégier | 5 255 communes, prix médian au m² par année depuis 2014, nombre de ventes, évolution depuis 2021, écart département/région/France. Fichier national (1 ligne par commune et par année) + synthèse | https://www.data.gouv.fr/datasets/prix-immobilier-par-commune-ventes-2014-a-2025-dvf-millesime-2026 |
| DVF géolocalisées (brut) | Transactions à la parcelle (volumineux). Exclut Alsace-Moselle et Mayotte | https://www.data.gouv.fr/datasets/demandes-de-valeurs-foncieres-geolocalisees |

### Primes d'assurance habitation (agrégé uniquement)
| Donnée | Granularité | Valeurs utiles |
|---|---|---|
| Le Comparateur Assurance (base 100 depuis 2019) | National | 100 € (2019) → 144 € (2026), soit +44 % en 7 ans |
| UFC-Que Choisir | National | +7,2 % en 2024 (279 € → 299 € HT) ; +8 à +11 % anticipés en 2025 |
| France Assureurs, bilan 2025 | National | 15 Md€ de cotisations habitation, +8,4 % vs 2024 ; ~4,2 M de sinistres, 7,9 Md€ |
| Meilleurtaux, étude juin 2026 | **Département**, 4 profils | De 89 € à 377 € par an ; Bouches-du-Rhône la plus chère (377 €) |
| Le Comparateur Assurance, page par ville | Ville (instantané) | https://www.lecomparateurassurance.com/assurance-habitation/prix/villes (vérifier les CGU avant tout relevé automatisé) |

### Statistiques de contexte (PDF, à retranscrire à la main)
- CCR via SDES, coût CatNat par péril : https://www.statistiques.developpement-durable.gouv.fr/edition-numerique/chiffres-cles-risques-naturels/8-sinistralite-liee-aux-catastrophes-naturelles (49,9 Md€ indemnisés 1982-2022)
- Argiles et maisons exposées : https://www.statistiques.developpement-durable.gouv.fr/edition-numerique/chiffres-cles-risques-naturels/23-retrait-gonflement-des-argiles (48 % du territoire métropolitain en exposition forte/moyenne, 10,4 M de maisons individuelles)
- ACPR, assureurs S2 2025 : https://acpr.banque-france.fr/system/files/2026-06/20260630_AS181_assureurs_S2_2025.pdf (coût des sinistres dommages aux biens : 10,7 Md€ en 2018 → 16,9 Md€ en 2023 ; hausse de la surprime CatNat au 01/01/2025)
- Cour des comptes, avril 2026, « L'assurance des catastrophes naturelles » : https://www.vie-publique.fr/files/rapport/pdf/303004.pdf

## 5. Modèle de données cible
Table `commune × année` (clé : **code INSEE de la commune**) :

| Colonne | Source |
|---|---|
| `code_insee`, `commune`, `departement`, `annee` | clé |
| `prix_m2_median`, `nb_ventes` | jeu prix par commune (DVF) |
| `nb_arretes_catnat` (annuel et cumul glissant), par aléa | GASPAR |
| `expo_rga` (faible / moyen / fort) | BRGM / Géorisques |
| `indice_prime_national` (base 100) | comparateur / UFC |
| `coef_prime_dept` (écart à la moyenne nationale) | Meilleurtaux |
| `prime_estimee` | calculée (voir section 3) |

## 6. Plan de travail proposé
1. **Prototype sur 10-15 villes** : Paris, Marseille, Nice, Lyon, Nantes, Toulouse, Montpellier, Bordeaux, Rennes, Lille, plus quelques communes à fort aléa argile.
2. Télécharger GASPAR et le fichier prix par commune ; filtrer ; joindre par code INSEE.
3. Calculer : corrélation (et décalée dans le temps) entre arrêtés CatNat cumulés et évolution du prix au m² ; comparaison des départements chers en prime avec leur sinistralité.
4. Livrer : CSV de la table, graphique(s), 5-10 lignes de lecture honnête (corrélation n'est pas causalité).
5. Étendre ensuite à toute la France, puis ajouter le score de risque par commune (CatNat + argile + inondation).

## 7. Pièges et règles
- **Ne jamais présenter la prime par ville comme une donnée observée** : c'est une estimation.
- **Ne pas mélanger les études de comparateurs** (profils, périodes, assureurs différents) : une source par axe.
- Jointures sur le **code INSEE** (attention aux fusions de communes et aux arrondissements Paris/Lyon/Marseille).
- DVF : Alsace-Moselle et Mayotte absentes ; ne pas conclure sur ces territoires.
- Ne publier aucune donnée individuelle (DVF contient des données à caractère personnel : réutilisation sans ré-identification).
- Citer les sources dans les livrables ; ne pas inventer de chiffres.

## 8. État d'avancement
- Recherche des jeux de données : **faite** (liste ci-dessus).
- Téléchargement et calcul : **non fait**. L'environnement de l'assistant précédent bloquait `www.data.gouv.fr` (connexion refusée). Si ton environnement a le même blocage, demande à l'utilisateur d'autoriser le domaine dans ses paramètres, ou de te fournir les deux CSV (prix par commune, GASPAR).
- Aucun résultat chiffré n'existe encore pour ce projet.
