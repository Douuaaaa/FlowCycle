# FlowCycle — Dossier technique et trame de rapport final

## Problématique et périmètre
Comment exploiter à grande échelle les trajets de vélos en libre-service pour comprendre la demande, comparer les stations, détecter des usages atypiques et anticiper l'usage ? Le prototype est conçu pour l'analyste et le gestionnaire de mobilité. Il apporte des indicateurs d'aide à la décision, ne pilote pas physiquement les stations et ne se connecte pas au flux réel.

## Architecture

```mermaid
flowchart LR
 A[CSV Citi Bike] --> C[PySpark DataFrames]
 B[CSV météo Open-Meteo] --> C
 C --> D[Nettoyage et jointure horaire]
 D --> E[Parquet trajets propres]
 E --> F[RDD et Spark SQL]
 E --> G[MLlib prévision]
 E --> H[Anomalies statistiques]
 E --> I[Rejeu JSON]
 I --> J[Structured Streaming]
 F --> K[Exports Parquet et JSON]
 G --> K
 H --> K
 J --> K
 F --> L[GraphX Scala]
 L --> K
 K --> M[Dashboard Streamlit]
```

## Cas d'utilisation
- Analyste : importer/générer, lancer batch, contrôler les rejets, entraîner ML, lancer replay et streaming.
- Gestionnaire : sélectionner période/station, lire KPI, comparer profils et météo, consulter anomalies, prévision et relations de stations.

## Dictionnaire de données
| Champ | Type | Interprétation |
|---|---|---|
| ride_id | string | Identifiant unique, obligatoire |
| rideable_type | string | Type de vélo |
| started_at, ended_at | timestamp | Début et fin, heure NYC |
| start_station_id, end_station_id | string | Stations ; UNKNOWN si absentes |
| start_station_name, end_station_name | string | Libellés |
| start_lat, start_lng, end_lat, end_lng | double | Coordonnées |
| member_casual | string | Profil usager |
| duration_min | double | (fin - début)/60 |
| hour_ts | timestamp | Heure de début tronquée |
| date | date | Jour de début |
| temperature_2m | double | °C |
| precipitation | double | mm |
| cloud_cover | double | % |

## Correspondance avec le cahier des charges
| Exigence | Mise en œuvre |
|---|---|
| F01 Import | data.py, 2 modes |
| F02 Nettoyage | DataFrames + motifs des rejets |
| F03 Usage global | SQL, KPIs pondérés |
| F04 Par station | Classement, historique filtré |
| F05 Temporalité | Heure, jour, semaine, mois, week-end |
| F06 Profils | Groupements member/casual, types de vélo |
| F07 Météo | LEFT JOIN par heure, moyenne par conditions |
| F08 Dashboard | Streamlit, 8 rubriques |
| F09 Anomalies | P99 durée et z-score station |
| F10 Prédiction | RandomForestRegressor, split chronologique, baseline |
| F11 Streaming | Fichiers JSON, micro-lots, checkpoint, déduplication |
| Extension GraphX | Scala, PageRank et degrés pondérés |

## Détail des traitements Spark
1. **RDD** : chaque ligne fournit (profil,1). map puis reduceByKey additionne le nombre de trajets par profil. Le résultat doit être identique à groupBy().count() DataFrame.
2. **DataFrames** : typage des colonnes, contrôle de dates invalides, suppression de durée nulle/négative, dédoublonnage par ride_id. En cas de doublon, tri par dates puis empreinte SHA-256 pour sélectionner une version de façon déterministe. Les lignes rejetées sont conservées en Parquet.
3. **Spark SQL** : GROUP BY date, heure, station, profil et type vélo ; COUNT et SUM de durée. La durée moyenne globale est obtenue par somme des durées / nombre total de trajets, pas par moyenne simple des moyennes.
4. **Jointure météo** : troncature à l'heure du départ et LEFT JOIN, pour conserver les trajets même sans météo. Les analyses météo sont calculées sur les heures complètement renseignées.
5. **Anomalies** : percentile 99 des durées. Les trajets strictement supérieurs sont signalés. Pour les stations : z=(n−moyenne)/écart-type, seuil absolu 3, au moins 5 heures actives. Il s'agit de signaux exploratoires.
6. **MLlib** : prévision de la demande (nombre de départs par heure toutes stations). Constituer une grille horaire avec zéro lorsque aucun départ n'est enregistré dans la période. Variables : heure, jour de semaine, week-end, heure cyclique, température, précipitations, nébulosité. RandomForestRegressor (40 arbres, profondeur 7, seed 42), train 80 % antérieur / test 20 % postérieur sans mélange aléatoire. Baseline : moyenne d'usage par heure du jour apprise uniquement sur train. MAE = moyenne(|y−ŷ|), RMSE = racine de la moyenne((y−ŷ)²), R² = 1−RSS/TSS. Test avec météo historique observée ; futur conditionnel à la dernière météo disponible.
7. **Structured Streaming** : le rejeu lit des trajets propres puis les dépose par lots JSON. Une source surveille les fichiers, déduplique les identifiants, agrège les fenêtres horaires dans foreachBatch et écrit une sortie par batch_id de manière atomique. Le checkpoint conserve la progression et l'état. Les compteurs de la démo streaming ne sont pas additionnés au batch.
8. **GraphX** : stations = sommets, liaisons = arêtes orientées. Poids = nombre de trajets sur chaque arête. Le flux sortant/entrant s'obtient par aggregateMessages ; PageRank donne une centralité topologique non pondérée, pas une distance ni un taux d'occupation.

## Protocole de validation et résultats à documenter
| Test | Attendu | Résultat réel |
|---|---|---|
| Générateur reproductible | fichiers identiques à seed égale | Réussi dans l'environnement de préparation |
| Démo brute | 16 211 lignes dont 2 anomalies de qualité injectées | Généré |
| Nettoyage Spark | 16 209 valides, 1 doublon, 1 date invalide | À exécuter |
| Accord RDD/DF | identique | À exécuter |
| Météo | couverture mesurée et jointure horaire | À exécuter |
| Modèle | MAE/RMSE/R² + baseline | Lire ml_metrics.json |
| Rejeu | 2 000 trajets, total stable au deuxième rejeu | À exécuter |
| GraphX | station et scores/flux calculés | À exécuter |
| Dashboard | filtres et graphiques opérationnels | À exécuter |
| Performance | temps sur 2 volumes et même matériel | Lire bench_scale*.json |

Les résultats non exécutés doivent rester clairement indiqués comme tels jusqu'aux tests sur le poste. Ne pas décrire des performances de NYC en mode synthétique.

## Captures à faire pour le rapport final
1. Terminal Java 17 et PySpark.
2. quality.json et accord RDD/DataFrame.
3. Vue générale avec nombre de trajets et évolution horaire/journalière.
4. Comparatif stations et profils.
5. Analyse météo et couverture.
6. Tableau des anomalies.
7. Courbe observé/prédit et scores réellement mesurés.
8. Terminal streaming avec micro-lots puis vue Streaming.
9. Page Graphe et résultat GraphX.
10. Rapport de tests.

## Perspectives
Intégration de prévisions météo réelles, prévision par station avec variables de retard, évaluation glissante, traitement DST et rétention d'état streaming, visualisation géographique, exécution distribuée réelle et contrôle de la qualité des données historiques.
