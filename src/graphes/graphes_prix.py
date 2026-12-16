"""Graphiques de la partie immobilier + assurance et du croisement avec la météo (PNG).

Les agrégats sont calculés par Spark (jobs dvfplus, assurance, croisement) ; ce script ne fait
que les relire (quelques centaines de lignes), dessiner avec matplotlib et enregistrer les PNG :
    - dans data/processed/graphes/ (local, pour la démo et la présentation) ;
    - dans HDFS /data/processed/graphes/ (le sujet demande les données non textuelles dans HDFS).

Couleurs : une couleur fixe par ville, dans le même ordre partout (palette validée daltonisme) ;
le nom de la ville est écrit à côté de sa courbe (contraste faible de certaines couleurs sur blanc).
"""

import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.lines import Line2D  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # src/ : modules communs
from pyspark.sql import functions as F  # noqa: E402

from commun import LOCAL_OUT, PROCESSED, codes_villes_etude, lire_resultat, session  # noqa: E402

SORTIE_LOCALE = Path(LOCAL_OUT.removeprefix("file://")) / "graphes"   # data/processed[/france]/graphes

# Palette (light) : ordre fixe = identité de la ville sur tous les graphiques
COULEUR_VILLE = {"Paris": "#257de0", "Toulouse": "#f47230", "Rennes": "#00b894", "Montpellier": "#f2a600"}
ORDRE_VILLES = list(COULEUR_VILLE)
ENCRE, ENCRE_2, GRILLE, AXE = "#191919", "#666666", "#e7e7e7", "#c2c2c2"
SOURCE_PRIX = "Source : DVF+ open-data (Cerema), calcul ADRAI"
SOURCE_PRIME = "Prime : indice national Le Comparateur Assurance (base 100 en 2019) - estimation, pas une donnée par ville"

plt.rcParams.update({
    "figure.dpi": 150, "savefig.dpi": 150, "font.size": 9,
    "text.color": ENCRE, "axes.labelcolor": ENCRE_2, "xtick.color": ENCRE_2, "ytick.color": ENCRE_2,
    "axes.edgecolor": AXE, "axes.grid": True, "grid.color": GRILLE, "grid.linewidth": 0.6,
    "axes.spines.top": False, "axes.spines.right": False, "axes.titleweight": "bold",
    "axes.titlesize": 10, "axes.titlelocation": "left",
})


def titre(fig, titre_, sous_titre, source):
    fig.text(0.01, 0.985, titre_, fontsize=12, fontweight="bold", va="top")
    fig.text(0.01, 0.945, sous_titre, fontsize=9, color=ENCRE_2, va="top")
    fig.text(0.01, 0.01, source, fontsize=7, color=ENCRE_2, va="bottom")


def etiquettes_fin(ax, points, x_fin, decalage_min):
    """Étiquettes de fin de courbe, écartées verticalement si elles se chevauchent."""
    points = sorted(points, key=lambda p: p[1])
    positions = []
    for _, y, _ in points:
        positions.append(y if not positions or y - positions[-1] >= decalage_min else positions[-1] + decalage_min)
    for (texte, _, couleur), y in zip(points, positions):
        ax.annotate(texte, (x_fin, y), xytext=(6, 0), textcoords="offset points", va="center",
                    fontsize=8, color=ENCRE, fontweight="bold")
        ax.plot([], [], color=couleur)


def g1_prix_vs_prime(prix, assurance):
    """Prix au m² de chaque ville et prime nationale, tous en base 100 = 2019 (une seule échelle)."""
    fig, ax = plt.subplots(figsize=(8, 4.8))
    fig.subplots_adjust(top=0.83, bottom=0.12, left=0.07, right=0.80)
    points = []
    for v in ORDRE_VILLES:
        d = prix[(prix.ville == v) & prix.annee.between(2019, 2025)].sort_values("annee")
        base = d.loc[d.annee == 2019, "prix_m2_median"].iloc[0]
        idx = 100 * d.prix_m2_median / base
        ax.plot(d.annee, idx, color=COULEUR_VILLE[v], lw=2, marker="o", ms=4)
        points.append((f"{v}  {idx.iloc[-1] - 100:+.0f} %", idx.iloc[-1], COULEUR_VILLE[v]))
    p = assurance.drop_duplicates("annee").sort_values("annee")
    p = p[p.annee.between(2019, 2025)]
    ax.plot(p.annee, p.indice_prime_national, color=ENCRE, lw=2, ls=(0, (4, 2)), marker="s", ms=4)
    points.append((f"Prime assurance\n(indice national)  {p.indice_prime_national.iloc[-1] - 100:+.0f} %",
                   p.indice_prime_national.iloc[-1], ENCRE))
    etiquettes_fin(ax, points, 2025, 6)
    ax.axhline(100, color=AXE, lw=1)
    ax.set_xticks(range(2019, 2026))
    ax.set_ylabel("Base 100 en 2019")
    titre(fig, "Depuis 2019, la prime d'assurance a augmenté plus vite que le prix des logements",
          "Prix médian au m² (DVF+, logements anciens) et indice national de la prime habitation, base 100 en 2019",
          SOURCE_PRIX + "  ·  " + SOURCE_PRIME)
    return fig


def g2_prix_long_terme(prix):
    """Petits multiples : prix médian au m² 2014-2025, une échelle par ville (Paris est 3 fois plus cher)."""
    fig, axes = plt.subplots(2, 2, figsize=(8, 5.4), sharex=True)
    fig.subplots_adjust(top=0.84, bottom=0.09, hspace=0.35, wspace=0.25, left=0.08, right=0.97)
    for ax, v in zip(axes.flat, ORDRE_VILLES):
        d = prix[(prix.ville == v) & (prix.annee <= 2025)].sort_values("annee")
        ax.plot(d.annee, d.prix_m2_median, color=COULEUR_VILLE[v], lw=2)
        haut = d.loc[d.prix_m2_median.idxmax()]
        ax.annotate(f"{int(haut.prix_m2_median):,} €".replace(",", " "), (haut.annee, haut.prix_m2_median),
                    xytext=(0, 6), textcoords="offset points", ha="center", fontsize=7, color=ENCRE)
        fin = d.iloc[-1]
        ax.annotate(f"{int(fin.prix_m2_median):,} €".replace(",", " "), (fin.annee, fin.prix_m2_median),
                    xytext=(0, -12), textcoords="offset points", ha="center", fontsize=7, color=ENCRE)
        ax.set_title(v)
        ax.set_ylim(0, d.prix_m2_median.max() * 1.2)
        ax.set_xticks([2014, 2017, 2020, 2023, 2025])
    titre(fig, "Les prix ont culminé entre 2021 et 2023, puis reculé dans les 4 villes",
          "Prix médian au m², logements anciens, 2014-2025 - échelle propre à chaque ville",
          SOURCE_PRIX)
    return fig


def g3_mensuel_episodes(serie):
    """Prix mensuel par ville, avec les mois où un épisode météo marquant a eu lieu."""
    marqueurs = {"tempete": ("^", "Tempête (rafale ≥ 90 km/h)"),
                 "fortes_pluies": ("v", "Fortes pluies (≥ 40 mm / jour)"),
                 "canicule": ("s", "Canicule (seuils Météo-France)")}
    niveau = {"tempete": 0.0, "fortes_pluies": 1.0, "canicule": 2.0}   # une ligne par type : pas de superposition
    fig, axes = plt.subplots(4, 1, figsize=(8, 8), sharex=True)
    fig.subplots_adjust(top=0.86, bottom=0.08, hspace=0.5, left=0.09, right=0.97)
    serie = serie.copy()
    serie["t"] = serie.annee + (serie.mois - 1) / 12
    for ax, v in zip(axes, ORDRE_VILLES):
        d = serie[serie.ville == v].sort_values("t")
        ax.plot(d.t, d.prix, color=COULEUR_VILLE[v], lw=2)
        etendue = d.prix.max() - d.prix.min()
        pas = etendue * 0.12
        bas = d.prix.min() - pas * 3.5
        for typ, (m, _) in marqueurs.items():
            e = d[d[f"episodes_{typ}"] > 0]
            ax.scatter(e.t, [bas + niveau[typ] * pas] * len(e), marker=m, s=30, color=ENCRE,
                       edgecolor="white", linewidth=1, zorder=3)
        ax.set_ylim(bas - pas, d.prix.max() + pas)
        ax.set_title(f"{v} - prix médian au m² du mois", fontsize=9)
    legende = [Line2D([], [], marker=m, ls="", color=ENCRE, markersize=6, label=lbl) for m, lbl in marqueurs.values()]
    fig.legend(handles=legende, loc="upper left", bbox_to_anchor=(0.01, 0.925), ncol=3, frameon=False, fontsize=8)
    titre(fig, "Mois par mois, les épisodes météo ne laissent pas de trace visible sur les prix",
          "Prix médian au m² mensuel (juil. 2021 - juin 2026) et mois avec un épisode météo marquant (station NOAA de la ville)",
          "Sources : Statistiques DVF (Etalab), stations NOAA (partie météo ADRAI)  ·  "
          "Épisodes 2025 incomplets pour les tempêtes (données NOAA arrêtées au 24/08/2025)")
    return fig


def g4_correlations(corr, effet):
    """Corrélations intra-ville et effet moyen des épisodes : barres horizontales, une seule échelle par panneau."""
    noms = {"jours_dangereux": "Jours dangereux (tous types)", "jours_canicule": "Jours de canicule",
            "jours_fortes_pluies": "Jours de fortes pluies", "jours_tempete": "Jours de tempête",
            "jours_secheresse": "Jours de sécheresse"}
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(10, 5.2), gridspec_kw={"width_ratios": [3, 2]})
    fig.subplots_adjust(top=0.72, bottom=0.13, left=0.22, right=0.97, wspace=0.55)

    ordre = list(noms)
    for i, ind in enumerate(ordre):
        for decal, dy, couleur in (("meme_annee", -0.18, ENCRE_2), ("annee_suivante", 0.18, AXE)):
            ligne = corr[(corr.indicateur == ind) & (corr.decalage == decal)]
            if ligne.empty or ligne.r_intra_ville.isna().all():
                continue
            r = float(ligne.r_intra_ville.iloc[0])
            ax1.barh(i + dy, r, height=0.32, color=couleur, edgecolor="white", linewidth=1)
            ax1.annotate(f"{r:+.2f}".replace(".", ","), (r, i + dy), xytext=(4 if r >= 0 else -4, 0), textcoords="offset points",
                         ha="left" if r >= 0 else "right", va="center", fontsize=7, color=ENCRE)
    ax1.axvspan(-0.5, 0.5, color=GRILLE, alpha=0.6, zorder=0)
    ax1.axvline(0, color=AXE, lw=1)
    ax1.set_yticks(range(len(ordre)), [noms[o] for o in ordre])
    ax1.invert_yaxis()
    ax1.set_xlim(-1, 1)
    ax1.set_xlabel("Corrélation avec l'évolution du prix (intra-ville)")
    ax1.set_title("Jours d'épisodes et évolution annuelle du prix")
    fig.legend(handles=[Line2D([], [], color=ENCRE_2, lw=6, label="même année (n = 20)"),
                        Line2D([], [], color=AXE, lw=6, label="année suivante (n = 16)"),
                        Line2D([], [], color=GRILLE, lw=6, label="zone non significative (|r| < 0,5 environ)")],
               loc="upper left", bbox_to_anchor=(0.01, 0.865), ncol=3, frameon=False, fontsize=8)

    libelles = {"canicule": "Canicule", "fortes_pluies": "Fortes pluies", "tempete": "Tempête"}
    effet = effet.sort_values("type")
    y = range(len(effet))
    ax2.barh(list(y), effet.ecart_prix_moyen_pts, xerr=effet.ecart_prix_ecart_type, height=0.5,
             color=ENCRE_2, ecolor=AXE, capsize=3)
    for i, (_, l) in enumerate(effet.iterrows()):
        ax2.annotate(f"{l.ecart_prix_moyen_pts:+.1f} pt  (n = {l.n_mois_avec_episode})".replace(".", ","), (3.9, i),
                     xytext=(0, 14), textcoords="offset points", ha="right", fontsize=7, color=ENCRE)
    ax2.axvline(0, color=AXE, lw=1)
    ax2.set_yticks(list(y), [libelles[t] for t in effet.type])
    ax2.invert_yaxis()
    ax2.set_xlim(-4, 4)
    ax2.set_xlabel("Écart à la normale du mois (points de %)")
    ax2.set_title("Prix 3 mois après")

    titre(fig, "Aucun lien solide entre épisodes météo et prix, sur 4 villes et 5 ans",
          "Gauche : corrélations intra-ville 2021-2025. Droite : évolution du prix 3 mois après un épisode,\n"
          "comparée au même mois des autres années (barre = moyenne, trait = écart-type).",
          "Sources : DVF+ (Cerema), Statistiques DVF (Etalab), stations NOAA  ·  "
          "Corrélation n'est pas causalité ; échantillon très petit")
    return fig


def enregistrer(spark, fig, nom):
    SORTIE_LOCALE.mkdir(parents=True, exist_ok=True)
    local = SORTIE_LOCALE / f"{nom}.png"
    fig.savefig(local, facecolor="white")
    plt.close(fig)
    # copie dans HDFS via l'API Hadoop de la JVM Spark
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    cible = jvm.org.apache.hadoop.fs.Path(f"{PROCESSED}/graphes/{nom}.png")
    fs = cible.getFileSystem(conf)
    fs.copyFromLocalFile(False, True, jvm.org.apache.hadoop.fs.Path(f"file://{local}"), cible)
    print(f"[adrai] graphique : {nom}.png (local + HDFS)")


def main():
    spark = session("graphes")
    etude = F.col("code_commune_ville").isin(codes_villes_etude(spark))   # en prod, les tables couvrent la France
    prix = lire_resultat(spark, "dvfplus/prix_m2_ville_annee").where(etude).select("ville", "annee", "prix_m2_median").toPandas()
    assurance = lire_resultat(spark, "assurance/prix_assurance_ville_annee").where(etude).select(
        "ville", "annee", "indice_prime_national").toPandas()
    serie = lire_resultat(spark, "croisement/prix_mensuel_meteo").toPandas()
    corr = lire_resultat(spark, "croisement/correlations").toPandas()
    effet = lire_resultat(spark, "croisement/effet_episodes").toPandas()

    enregistrer(spark, g1_prix_vs_prime(prix, assurance), "1_prix_vs_prime_base100")
    enregistrer(spark, g2_prix_long_terme(prix), "2_prix_m2_2014_2025")
    enregistrer(spark, g3_mensuel_episodes(serie), "3_prix_mensuel_episodes_meteo")
    enregistrer(spark, g4_correlations(corr, effet), "4_correlations_meteo_prix")
    spark.stop()


if __name__ == "__main__":
    main()
