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
| Python                 | Analyse, modélisation            |
| Spark MLlib            | Modèles de machine learning      |
| Jupyter Notebook       | Exploration et restitution       |

## Structure du projet

```
ADRAI_project/
├── data/            # Données brutes et transformées (non versionnées)
├── notebooks/       # Exploration et analyses
├── src/             # Code source (ingestion, traitement, modèles)
├── docs/            # Documentation et rapport
└── README.md
```

## Installation

```bash
git clone https://github.com/calebModeste/ADRAI_project.git
cd ADRAI_project
pip install -r requirements.txt
```

Prérequis : Python 3.9+ et Java 8/11/17 (nécessaire à Spark).

## Utilisation

```bash
# Exemple : lancer un traitement Spark
spark-submit src/main.py
```

## Groupe

| Membre                    | GitHub                                           |
| ------------------------- | ------------------------------------------------ |
| **Tsiba Modeste Caleb N** | [@calebModeste](https://github.com/calebModeste) |
| **James MBA FONGANG**     | [@jamesMBA](https://github.com/Lexinvoice)       |

---

_Projet académique – Master IA_
