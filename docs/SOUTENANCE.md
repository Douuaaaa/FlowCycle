# Soutenance FlowCycle — proposition de 10 minutes

1. **Contexte, 1 min (Douaa)** : « Les services de vélos partagés génèrent beaucoup de trajets. Notre objectif est de transformer ces enregistrements en indicateurs pour aider un gestionnaire à comprendre la demande. »
2. **Sources et qualité, 2 min (Manal)** : expliquer CSV Citi Bike, données horaires météo, validation des dates, doublons et calcul de durée. Montrer la provenance réelle ou synthétique.
3. **Architecture Spark, 2 min (Wiam)** : RDD map/reduceByKey, DataFrames, SQL, Parquet. Montrer l'accord RDD/DF et expliquer pourquoi la moyenne de durée est pondérée.
4. **Prédiction et anomalies, 2 min (Salma)** : expliquer P99, z-score, Random Forest, split chronologique et baseline. Présenter les métriques obtenues, sans les inventer.
5. **Simulation et conclusion, 3 min (équipe)** : présenter interface, filtres, évolution d'usage, replay JSON et GraphX si lancé. Conclure sur les limites et perspectives.

Répartition proposée, à confirmer avec l'équipe.

## Questions probables et réponses
- Pourquoi Spark plutôt que Pandas ? Spark partitionne les données et permet de paralléliser les calculs ; Pandas est utile pour les résultats agrégés de l'interface.
- RDD vs DataFrame ? RDD est bas niveau ; DataFrame porte un schéma et Spark peut optimiser les opérations.
- Pourquoi LEFT JOIN météo ? Ne pas perdre un trajet en absence de météo.
- Pourquoi split chronologique ? Pour éviter d'entraîner le modèle sur des observations postérieures à la période test.
- Pourquoi Random Forest ? Pour modéliser des relations non linéaires entre calendrier, météo et demande ; comparer à une baseline est indispensable.
- MAE vs RMSE ? Les deux sont en trajets/heure ; RMSE pénalise davantage les grandes erreurs.
- R² négatif ? Le modèle fait moins bien qu'une référence constante sur le test ; c'est possible.
- Pourquoi le checkpoint ? Il conserve l'avancement et l'état du dédoublonnage pour la reprise.
- Streaming réel ? Non, rejeu historique contrôlé. Les nouveaux fichiers simulent les arrivées.
- GraphX ? Graphe orienté des trajets, nombre de liaisons et centralité ; ne calcule pas les routes réelles.
- L'anomalie est-elle une panne ? Non, c'est un signal à examiner.
- Démo et données réelles ? Les données démo sont explicitement synthétiques. Les conclusions réelles exigent le téléchargement officiel puis l'exécution.
