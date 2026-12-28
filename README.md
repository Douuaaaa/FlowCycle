# FlowCycle — Analyse intelligente de l’usage des vélos en libre-service

EMSI Marrakech · 5e année Génie informatique, IA & Data  
Module Processus décisionnel Big Data · 2026–2027  
Encadrement : Pr. Meriem BENHADDI  
Équipe : Douaa BOUKOUB, Manal DAHOU, Wiam TALBI ALAMI IDRISSI, Salma ELFATAOUI.

## 1. Objectif

Analyser les trajets Citi Bike de New York, les enrichir par la météo horaire, détecter les trajets atypiques, estimer la demande et rejouer des trajets historiques en streaming. L'application porte le nom **FlowCycle** (le PDF de proposition utilise aussi MobilityPulse ; un seul nom est retenu dans le code).

Deux modes indépendants :
- **demo** : données fictives reproductibles générées localement (16 209 trajets valides générés + 1 doublon + 1 date invalide, 28 jours, 672 observations météo), pour une démonstration rapide hors téléchargement.
- **real** : fichiers officiels Citi Bike et Open-Meteo téléchargés localement. Janvier 2024 est proposé comme premier mois (schéma récent, sans changement d'heure). Le volume théorique de l'ensemble Citi Bike ne constitue pas un volume effectivement testé.

Les résultats Spark ne sont créés qu'après exécution. Aucun score de prédiction, temps Spark ou résultat officiel n'est inventé.

## 2. Installation sur MacBook Apple Silicon (M4)

Cloner le dépôt ou décompresser l'archive. Dans Terminal, aller dans le dossier **FlowCycle** (adapter le chemin à l'emplacement réel).

```bash
git clone https://github.com/Douuaaaa/FlowCycle.git
cd FlowCycle
brew install openjdk@17 python@3.11
export JAVA_HOME="$(brew --prefix openjdk@17)/libexec/openjdk.jdk/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"
java -version
python3.11 --version
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
export PYSPARK_PYTHON="$(which python)"
export SPARK_LOCAL_IP=127.0.0.1
python -c "import pyspark; print(pyspark.__version__)"
```

Si Homebrew n'est pas installé : suivre https://brew.sh/ ; ne pas utiliser Java 21 pour Spark 3.5.7. A chaque nouveau terminal, rouvrir le dossier, activer .venv et réexporter JAVA_HOME, PYSPARK_PYTHON et SPARK_LOCAL_IP. PySpark installe les scripts Spark dont spark-shell ; vérifier `command -v spark-shell`. Aucun cluster ni base MySQL n'est imposé par le PDF.

## 3. Premier lancement : démonstration

```bash
# Générer les données fictives avec une graine fixe
python -m flowcycle.data demo
# Batch : nettoyage, jointure, RDD, SQL, indicateurs, anomalies
python -m flowcycle.pipeline --dataset demo
# Machine Learning : entraînement, test, prévision 24 h
python -m flowcycle.ml --dataset demo
# Interface
streamlit run app.py
```

Ouvrir l'URL indiquée par Streamlit (habituellement http://localhost:8501). Si port occupé : `streamlit run app.py --server.port 8510`.

Raccourci après installation : `./run_all.sh demo`. Ne pas relancer batch/ML pendant une consultation ou un streaming. Pour changer de volume, arrêter les processus, supprimer les sorties du mode concerné si souhaité (voir §7), et régénérer.

## 4. Mode données réelles

```bash
python -m flowcycle.data real --months 202401
python -m flowcycle.pipeline --dataset real
python -m flowcycle.ml --dataset real
streamlit run app.py
```

Choisir « Citi Bike officiel » dans la barre latérale. L'import télécharge toutes les parties CSV du ZIP, et la météo horaire dans le fuseau America/New_York. Plusieurs mois consécutifs sont possibles : `--months 202401 202402` (besoin de plus d'espace). Vérifier les conditions d'utilisation Citi Bike et Open-Meteo, et ne pas redistribuer leurs données sans autorisation. Ne pas mélanger les anciennes colonnes pré-2021 et les récentes. En cas de changement de format ou d'URL, télécharger le ZIP depuis le lien officiel et placer ses CSV dans data/raw/real/trips, puis fournir weather.csv selon le schéma documenté.

## 5. Rejeu streaming (3 terminaux)

Préparer batch au préalable. Terminal 1 (environnement activé) :
```bash
python -m flowcycle.stream --dataset demo
```
Terminal 2 :
```bash
python -m flowcycle.replay --dataset demo --limit 2000 --chunk 250 --delay 2
```
Terminal 3 : `streamlit run app.py`. Aller dans Streaming, cliquer Actualiser. Les micro-lots de fichiers JSON sont ingérés et les compteurs affichés. Arrêter le streaming avec Ctrl+C. Pour un test non interactif, lancer replay puis `python -m flowcycle.stream --dataset demo --once`. Rejouer les mêmes trajets ne doit pas incrémenter le total (checkpoint conservé ; dédoublonnage global des ride_id). Le flux est un rejeu historique, distinct du batch, non un flux de stations en direct.

## 6. GraphX (Scala)

```bash
./run_graph.sh demo
```

Le script Spark Shell utilise véritablement GraphX : sommet = station, arête orientée = liaison, poids = nombre de départs entre deux stations. Il calcule flux entrants/sortants pondérés et PageRank topologique non pondéré (12 itérations). Le résultat est écrit dans outputs/demo/graph_metrics. Actualiser l'interface, onglet Graphe. Les liaisons ne sont pas des itinéraires routiers. Cette extension est optionnelle dans le PDF ; les arêtes Spark SQL restent disponibles sans GraphX.

## 7. Tests et changement de volume

```bash
python -m unittest discover -s tests -v
```

Le résultat attendu du test Spark : 1 trajet valide, 3 rejets (doublon, date invalide, durée négative). Valider ensuite le jeu de démo : quality.json doit donner 16 209 valides et 2 rejets ; RDD = DF. ML : valeurs réellement mesurées dans ml_metrics.json. Streaming démo : 2 000 trajets uniques après le premier rejeu ; même total après rejeu identique.

Pour redémarrer **uniquement** la simulation de flux, arrêter tous les processus de streaming puis déplacer ensemble les trois dossiers stream_in, stream_results, checkpoint (ne pas effacer un seul dossier). Exemple depuis la racine :
```bash
mkdir -p backup_stream
mv outputs/demo/stream_in outputs/demo/stream_results outputs/demo/checkpoint backup_stream/
```
Pour benchmarker, générer des volumes croissants, traiter, et conserver les quality.json distincts.
```bash
python -m flowcycle.data demo --scale 1
python -m flowcycle.pipeline --dataset demo
cp outputs/demo/quality.json bench_scale1.json
python -m flowcycle.data demo --scale 6
python -m flowcycle.pipeline --dataset demo
cp outputs/demo/quality.json bench_scale6.json
```
Ces volumes sont approximatifs ; lire raw_rows et batch_seconds effectivement mesurés. Régénérer la démo standard puis relancer batch et ML avant la soutenance.

## 8. Organisation

| Fichier | Rôle |
|---|---|
| flowcycle/data.py | Génération CSV et téléchargement réel |
| flowcycle/pipeline.py | DataFrames, RDD, Spark SQL, météo, anomalies |
| flowcycle/ml.py | Spark MLlib, Random Forest, baseline, métriques |
| flowcycle/stream.py | Structured Streaming, checkpoint et micro-lots |
| flowcycle/replay.py | Simulation de source de fichiers JSON |
| graphx/stations.scala | GraphX Scala |
| app.py | Tableau de bord Streamlit |
| tests/ | Tests du générateur et du nettoyage |
| docs/ | Dossier technique, validation et préparation de présentation |

Le répertoire outputs contient Parquet (traitement analytique), JSON (résumé qualité / métriques) et checkpoint (état du flux). Le séparateur demo/real empêche de confondre les sources. Les résultats restent locaux.

## 9. Limites et dépannage

- Les CSV synthétiques sont fictifs. Seul le mode réel permet d'étudier NYC. L'absence de données météo n'exclut pas un trajet des indicateurs historiques, mais exclut les heures incomplètes de l'entraînement ML.
- Les timestamps de Citi Bike sont interprétés comme temps local NYC ; commencer avec janvier 2024. Aux changements d'heure, les heures répétées ou manquantes peuvent être ambiguës sans offset explicite. Les heures aux bornes de l'historique sont exclues de l'apprentissage.
- Le dashboard consulte des agrégats, pas les millions de lignes brutes. Pour une période très longue, choisir un filtre date/station avant d'afficher.
- Station UNKNOWN conservée pour les statistiques globales mais écartée du graphe. Les statistiques de rang portent sur les départs. La météo représente un point NYC, pas chaque station.
- Les alertes P99 et z-score sont exploratoires ; elles ne prouvent pas une panne. Les seuils sont calculés sur l'historique complet, pas comme un détecteur opérationnel prospectif.
- ML : test chronologique avec météo historique observée ; scénario futur conditionnel à la dernière météo, sans API de prévision réelle. Un meilleur modèle n'est pas garanti.
- Streaming sans watermark : mémoire d'état proportionnelle au nombre de ride_id uniques, acceptable pour un rejeu borné. En production, définir une politique de rétention.
- En cas d'erreur Java Gateway : vérifier JAVA_HOME (17), Python 3.11, SPARK_LOCAL_IP. Si mémoire insuffisante, commencer par demo et réduire SPARK_PARTITIONS ou le volume.
- L'installation Spark n'a pas été possible dans l'environnement de préparation ; les tests de bout en bout Spark, GraphX et l'interface restent à exécuter sur le Mac.

## 10. Sources

- Citi Bike System Data : https://citibikenyc.com/system-data
- Archives Citi Bike : https://s3.amazonaws.com/tripdata/index.html
- Open-Meteo Historical Weather API : https://open-meteo.com/en/docs/historical-weather-api
- Spark 3.5.7 PySpark : https://spark.apache.org/docs/3.5.7/api/python/
- RDD : https://spark.apache.org/docs/3.5.7/rdd-programming-guide.html
- SQL : https://spark.apache.org/docs/3.5.7/sql-programming-guide.html
- MLlib : https://spark.apache.org/docs/3.5.7/ml-classification-regression.html
- Structured Streaming : https://spark.apache.org/docs/3.5.7/structured-streaming-programming-guide.html
- GraphX : https://spark.apache.org/docs/3.5.7/graphx-programming-guide.html
- Streamlit : https://docs.streamlit.io/
