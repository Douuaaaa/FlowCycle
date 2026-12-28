# État de validation à la livraison

- Scripts Python : compilation syntaxique contrôlée avec compileall.
- Test unitaire du générateur et de sa reproductibilité : réussi.
- Démo générée : 16 209 trajets valides, 1 doublon exact, 1 enregistrement à date invalide ; 672 heures de météo fictive.
- Test Spark : ignoré automatiquement car PySpark ne pouvait pas être installé dans l'environnement de préparation (index de paquets inaccessible).
- PySpark, MLlib, GraphX, Streamlit et téléchargement officiel : à vérifier sur Mac avec les instructions du README. Ne pas présenter ces modules comme testés de bout en bout.
