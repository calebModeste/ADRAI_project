# Tables de référence (saisies à la main, versionnées)

| Fichier | Contenu | Source |
|---|---|---|
| `villes.csv` | Les 23 codes INSEE du périmètre actuel (les 4 villes de la partie météo) : Toulouse, Rennes, Montpellier + les 20 arrondissements de Paris. `code_commune_ville` = code de la commune entière (75056 pour Paris), pour joindre avec CatNat/météo ; `ville` = même nom que dans work/config.py. | Généré depuis le fichier Terralyse (DVF) |
| `assurance_indice_national.csv` | Indice national du prix de l'assurance habitation, base 100 en 2019, de 2019 à 2026 | Le Comparateur Assurance, baromètre de juillet 2026 (graphique p. 2) |
| `assurance_prix_villes.csv` | Prime moyenne par ville (instantané) et moyenne nationale du même site | lecomparateurassurance.com, pages « prix par ville », relevé manuel le 16/12/2026 |

## Points à connaître

- **Aucune de ces valeurs n'est une prime observée par ville et par année.** La prime par ville et par année est une **estimation** :
  `prime_estimee(ville, année) = prime_moyenne_ville(année_ref) × indice_national(année) / indice_national(année_ref)`.
- `moyenne_nationale_eur = 174` : la page « villes » ne l'écrit pas directement. Elle est **déduite** de la phrase « Reims (143 €) : 31 € de moins que la moyenne nationale ». À vérifier.
- `annee_reference = 2025` : l'étude du site couvre juillet 2024 à juillet 2025 ; on la rattache à 2025 (convention).
- Le profil (locataire/propriétaire, appartement/maison) n'est pas précisé pour les prix par ville : on compare des moyennes « tous profils ».
- Lyon, Montpellier et Bordeaux n'ont pas de valeur : la prime estimée reste vide pour elles tant qu'elles ne sont pas relevées.
- Une seule source pour l'axe assurance (Le Comparateur Assurance), pour ne pas mélanger des études aux profils différents. L'étude Meilleurtaux (juin 2026, par département) ne donne publiquement qu'un seul de nos départements (Bouches-du-Rhône, famille propriétaire, 377,39 €) : non utilisée.
- Vérifier les CGU de lecomparateurassurance.com avant tout relevé automatisé.
