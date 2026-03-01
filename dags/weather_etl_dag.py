import os
import sqlite3
import requests
import pandas as pd
from datetime import datetime, timedelta
from dotenv import load_dotenv
import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator

# --- CONFIGURATION ---
load_dotenv()
API_KEY = os.getenv('OPENWEATHER_API_KEY')
CITY = "New York"
BASE_URL = "http://api.openweathermap.org/data/2.5/weather"
DB_PATH = os.path.join(os.getenv('AIRFLOW_HOME', '/tmp'), 'weather_data.db')

# --- FONCTIONS ETL ---

def extract_weather_data(ti):
    """
    Extrait les données brutes de l'API OpenWeatherMap.
    Consigne: Minimum 7 variables.
    """
    if not API_KEY:
        raise ValueError("ERREUR: La clé OPENWEATHER_API_KEY n'est pas définie dans .env")
        
    params = {
        'q': CITY,
        'appid': API_KEY
    }
    
    response = requests.get(BASE_URL, params=params)
    data = response.json()
    
    if response.status_code != 200:
        raise Exception(f"Erreur API: {data.get('message', 'Erreur inconnue')}")
    
    # On transmet les données brutes à la tâche suivante via XCom
    ti.xcom_push(key='raw_weather_data', value=data)
    print(f"Données extraites pour {CITY} avec succès.")

def transform_weather_data(ti):
    """
    Effectue les transformations sur les données brutes.
    Consigne: Minimum 5 transformations.
    """
    data = ti.xcom_pull(key='raw_weather_data', task_ids='extract_weather')
    
    # 1. Extraction des variables (9 variables extraites)
    city_name = data['name']
    temp_k = data['main']['temp']           # Temp en Kelvin
    feels_like_k = data['main']['feels_like'] # Ressenti en Kelvin
    pressure = data['main']['pressure']     # Pression en hPa
    humidity = data['main']['humidity']     # Humidité en %
    wind_speed = data['wind']['speed']      # Vitesse du vent en m/s
    description = data['weather'][0]['description']
    visibility = data.get('visibility', 0)
    timestamp_raw = data['dt']
    
    # 2. Application des 5 transformations minimum :
    # Transformation 1: Kelvin en Celsius (Température)
    temp_c = round(temp_k - 273.15, 2)
    
    # Transformation 2: Kelvin en Celsius (Ressenti)
    feels_like_c = round(feels_like_k - 273.15, 2)
    
    # Transformation 3: hPa en mmHg (Pression) -> 1 hPa = 0.750062 mmHg
    pressure_mmhg = round(pressure * 0.750062, 2)
    
    # Transformation 4: Formatage du Timestamp en date lisible
    dt_object = datetime.fromtimestamp(timestamp_raw)
    formatted_date = dt_object.strftime('%Y-%m-%d %H:%M:%S')
    
    # Transformation 5: Capitalisation (Ville et Description)
    city_name = city_name.upper()
    description = description.capitalize()
    
    transformed_data = {
        'city': city_name,
        'temp_celsius': temp_c,
        'feels_like_celsius': feels_like_c,
        'pressure_mmhg': pressure_mmhg,
        'humidity_percent': humidity,
        'wind_speed_ms': wind_speed,
        'description': description,
        'visibility_m': visibility,
        'date_releve': formatted_date
    }
    
    ti.xcom_push(key='transformed_weather_data', value=transformed_data)
    print("Transformations effectuées avec succès.")

def load_weather_data(ti):
    """
    Charge les données transformées dans une table SQLite.
    """
    transformed_data = ti.xcom_pull(key='transformed_weather_data', task_ids='transform_weather')
    
    # Connexion à SQLite
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    
    # Création de la table si elle n'existe pas
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS weather_metrics (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            city TEXT,
            temp_celsius REAL,
            feels_like_celsius REAL,
            pressure_mmhg REAL,
            humidity_percent INTEGER,
            wind_speed_ms REAL,
            description TEXT,
            visibility_m INTEGER,
            date_releve TEXT,
            load_timestamp DATETIME DEFAULT CURRENT_TIMESTAMP
        )
    ''')
    
    # Insertion des données
    cursor.execute('''
        INSERT INTO weather_metrics (
            city, temp_celsius, feels_like_celsius, pressure_mmhg, 
            humidity_percent, wind_speed_ms, description, visibility_m, date_releve
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
    ''', (
        transformed_data['city'],
        transformed_data['temp_celsius'],
        transformed_data['feels_like_celsius'],
        transformed_data['pressure_mmhg'],
        transformed_data['humidity_percent'],
        transformed_data['wind_speed_ms'],
        transformed_data['description'],
        transformed_data['visibility_m'],
        transformed_data['date_releve']
    ))
    
    conn.commit()
    conn.close()
    print(f"Données chargées dans la base de données à l'emplacement: {DB_PATH}")

# --- DEFINITION DU DAG ---

default_args = {
    'owner': 'airflow',
    'start_date': pendulum.today('UTC').add(days=-1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'openweather_etl_pipeline',
    default_args=default_args,
    description='Pipeline ETL pour OpenWeatherMap (TP2)',
    schedule='@hourly'  # S'exécute toutes les heures
    
) as dag:

    task_extract = PythonOperator(
        task_id='extract_weather',
        python_callable=extract_weather_data,
    )

    task_transform = PythonOperator(
        task_id='transform_weather',
        python_callable=transform_weather_data,
    )

    task_load = PythonOperator(
        task_id='load_weather',
        python_callable=load_weather_data,
    )

    # Définition du workflow
    task_extract >> task_transform >> task_load
