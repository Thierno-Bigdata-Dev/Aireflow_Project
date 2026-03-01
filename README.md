# OpenWeatherMap Data Pipeline with Apache Airflow (TP2)

## 📌 Description du Projet
Ce projet est une pipeline de données (ETL) orchestrée par **Apache Airflow**. Il extrait des données météo en temps réel depuis l'API **OpenWeatherMap**, effectue plusieurs transformations, et charge les résultats dans une base de données **SQLite**.

Ce projet a été réalisé dans le cadre du **TP2 de Data Engineering**.

## 🚀 Fonctionnalités
- **Extraction** : Récupération de 9 variables clés (température, humidité, vent, etc.) via l'API OpenWeatherMap.
- **Transformation** : 
    - Conversion Kelvin vers Celsius.
    - Conversion hPa vers mmHg.
    - Formatage de la date (Timestamp vers lisible).
    - Normalisation du texte (Majuscules pour la ville).
- **Chargement** : Stockage persistant dans une base SQLite (`weather_data.db`).
- **Orchestration** : DAG Airflow planifié toutes les heures avec gestion des erreurs et des retries.

## 🛠️ Installation et Configuration

### Prérequis
- Python 3.10+
- WSL (pour les utilisateurs Windows)
- `uv` (recommandé pour la gestion des paquets)

### Étapes d'installation
1. **Clonage du projet** :
   ```bash
   git clone <votre-repo-url>
   cd openweather_airflow_pipeline
   ```

2. **Environnement virtuel et Dépendances** :
   ```bash
   uv venv
   source .venv/bin/activate
   uv pip install apache-airflow requests pandas python-dotenv pendulum
   ```

3. **Variables d'environnement** :
   Créez un fichier `.env` à la racine et ajoutez votre clé API :
   ```text
   OPENWEATHER_API_KEY=votre_cle_api_ici
   ```

4. **Initialisation d'Airflow** :
   ```bash
   export AIRFLOW_HOME=$(pwd)
   airflow standalone
   ```

## 📊 Utilisation
1. Accédez à l'interface Airflow : `http://localhost:8080`.
2. Connectez-vous avec l'utilisateur `admin` (mot de passe généré dans `standalone_admin_password.txt`).
3. Activez le DAG `openweather_etl_pipeline`.
4. Cliquez sur **Trigger DAG** pour lancer l'extraction manuellement.

## 📁 Structure du Projet
```text
.
├── dags/
│   └── weather_etl_dag.py    # Code source du DAG et de l'ETL
├── .env                      # Clé API (Cachée)
├── weather_data.db           # Base de données SQLite (Générée)
├── README.md                 # Documentation
└── .gitignore                # Fichiers à exclure de Git
```

## 🔒 Sécurité
Conformément aux bonnes pratiques, la clé API n'est **jamais stockée en dur** dans le code. Elle est chargée dynamiquement depuis le fichier `.env`.

---
*Réalisé par [Votre Nom]*
