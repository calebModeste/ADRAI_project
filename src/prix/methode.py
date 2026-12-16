"""Méthode de calcul du prix au m², commune à DVF (Etalab) et DVF+ (Cerema).

Alignée sur Terralyse, ce qui permet de contrôler nos chiffres :
    - une vente = un acte portant sur exactement un logement (maison ou appartement), dépendances admises ;
    - surface du logement entre SURFACE_MIN et SURFACE_MAX m², prix entre PRIX_M2_MIN et PRIX_M2_MAX €/m² ;
    - le neuf (VEFA) est compté à part, jamais dans les médianes "ancien" ;
    - médiane exacte, laissée vide sous MIN_VENTES ventes.

Les jobs produisent un DataFrame de ventes avec les colonnes
    code_insee, annee, type_logement ("Maison" / "Appartement"), neuf (bool), prix_m2
puis appellent agreger().
"""

from pyspark.sql import functions as F

SURFACE_MIN, SURFACE_MAX = 20, 500
PRIX_M2_MIN, PRIX_M2_MAX = 1000, 50000
MIN_VENTES = 5

VENTE = "Vente"
VEFA = "Vente en l'état futur d'achèvement"
MAISON, APPARTEMENT = "Maison", "Appartement"


def filtre_valeurs_aberrantes(df):
    """Garde les ventes dont la surface et le prix au m² sont dans les bornes de la méthode."""
    return df.where(
        F.col("surface").between(SURFACE_MIN, SURFACE_MAX)
        & F.col("prix_m2").between(PRIX_M2_MIN, PRIX_M2_MAX)
    )


def _mediane_si_assez(cond):
    """Médiane des prix_m2 vérifiant cond (vide sous MIN_VENTES ventes) et nombre de ventes."""
    n = F.sum(F.when(cond, 1).otherwise(0))
    return F.when(n >= MIN_VENTES, F.median(F.when(cond, F.col("prix_m2")))), n


def agreger(ventes, cle):
    """Médianes €/m² et nombres de ventes par (cle, annee)."""
    ancien = ~F.col("neuf")
    m_all, n_all = _mediane_si_assez(ancien)
    m_app, n_app = _mediane_si_assez(ancien & (F.col("type_logement") == APPARTEMENT))
    m_mai, n_mai = _mediane_si_assez(ancien & (F.col("type_logement") == MAISON))
    m_neuf, n_neuf = _mediane_si_assez(F.col("neuf"))
    return ventes.groupBy(cle, "annee").agg(
        F.round(m_all).cast("int").alias("prix_m2_median"),
        F.round(m_app).cast("int").alias("prix_m2_median_appartement"),
        F.round(m_mai).cast("int").alias("prix_m2_median_maison"),
        F.round(m_neuf).cast("int").alias("prix_m2_median_neuf"),
        n_all.alias("ventes"),
        n_app.alias("ventes_appartements"),
        n_mai.alias("ventes_maisons"),
        n_neuf.alias("ventes_neuf"),
    )


def agreger_par_ville(ventes, villes):
    """Agrège à l'échelle de la ville entière (Paris = 75056), clé de jointure avec la partie météo."""
    return (
        agreger(ventes.join(F.broadcast(villes), "code_insee"), "code_commune_ville")
        .join(villes.select("code_commune_ville", "ville", "code_departement").distinct(), "code_commune_ville")
        .orderBy("ville", "annee")
    )


def ecart_pct(col, ref):
    """Écart en % de col par rapport à ref, arrondi au dixième."""
    return F.round(100 * (F.col(col) / F.col(ref) - 1), 1)
