"""
ETL avec Redshift (classique) et S3 : crée un fichier CSV local, le charge dans S3, crée une table Redshift et importe les données.
"""
from datetime import datetime
import pandas as pd
from airflow import DAG
# from airflow.hooks.S3_hook import S3Hook
from airflow.models import Variable
# from airflow.operators.python_operator import PythonOperator
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.models.baseoperator import BaseOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
import requests
from datetime import datetime
import json
from airflow.models import Variable
import os
from airflow.utils.task_group import TaskGroup
from airflow.operators.empty import EmptyOperator




from airflow.models import BaseOperator

from airflow.providers.postgres.hooks.postgres import PostgresHook

default_args = {
    "owner": "airflow",
    "start_date": datetime(2022, 6, 1),
    "retries": 1,
}

class S3ToPostgresOperator(BaseOperator):
    # Permet de rendre ces champs dynamiques si besoin dans ton DAG
    template_fields = ("s3_bucket", "s3_key", "table", "schema")

    def __init__(self, s3_bucket, s3_key, table, postgres_conn_id, aws_conn_id, target_columns, schema="public", delimiter="," , *args, **kwargs):
        super().__init__(**kwargs)
        self.s3_bucket = s3_bucket
        self.s3_key = s3_key
        self.table = table
        self.postgres_conn_id = postgres_conn_id
        self.aws_conn_id = aws_conn_id
        self.schema = schema
        self.target_columns = target_columns
        self.delimiter = delimiter
        

    def execute(self, context) -> None:
        self.log.info(f"Étape 1 : Téléchargement du CSV {self.s3_key} depuis S3...")
        
        s3_hook = S3Hook(aws_conn_id=self.aws_conn_id)
        
        # Le hook S3 télécharge le fichier et le place dans un dossier temporaire sur le Worker Airflow
        fichier_local_temporaire = s3_hook.download_file(
            key=self.s3_key,
            bucket_name=self.s3_bucket
        )
        self.log.info(f"Fichier téléchargé temporairement ici : {fichier_local_temporaire}")

        self.log.info(f"Étape 2 : Insertion des données dans la table {self.schema}.{self.table}...")
        postgres_hook = PostgresHook(postgres_conn_id=self.postgres_conn_id)
        
        columns_str = ", ".join(self.target_columns)
        # La requête COPY de Postgres (très optimisée pour l'ingestion de CSV)
        # On part du principe que ton CSV a une ligne d'en-tête (HEADER)
        copy_sql = f"""
            COPY {self.schema}.{self.table} ({columns_str})
            FROM STDIN 
            WITH CSV HEADER DELIMITER AS '{self.delimiter}'
        """
        
        try:
            # copy_expert est une méthode spéciale du PostgresHook faite exprès pour ça !
            postgres_hook.copy_expert(sql=copy_sql, filename=fichier_local_temporaire)
            self.log.info(f"✅ Succès : Les données du CSV ont été chargées dans {self.schema}.{self.table}")
            
        except Exception as e:
            self.log.error(f"❌ Erreur lors de l'insertion dans Postgres : {e}")
            raise e
            
        finally:
            # Étape 3 : Nettoyage pour ne pas saturer le disque du Worker Airflow
            if os.path.exists(fichier_local_temporaire):
                os.remove(fichier_local_temporaire)
                self.log.info("Nettoyage : Fichier temporaire supprimé.")

def fetch_weather_data(ti):
    r = requests.get('https://api.weatherbit.io/v2.0/current?city=Paris&country=France&key=7528eed228514a51b18d6a2a37f8bc2c')
    data = r.json()['data'][0]
    
    # On convertit le dictionnaire Python en texte (string) JSON
    json_string = json.dumps(data, indent=4)
    
    now = datetime.now().strftime(format="%Y_%m_%d_%H_%M_%S")
    filename = f'weather_data_{now}.json'
    
    # On pousse directement le contenu JSON et le nom du fichier dans XCom
    ti.xcom_push(key="json_content", value=json_string)
    ti.xcom_push(key="filename", value=filename)

def _upload_to_s3(ti):
    # Récupération des données depuis la tâche précédente
    json_content = ti.xcom_pull(task_ids="pipeline_meteo_api.fetch_weather_task", key="json_content") # ajout de pipeline_meteo_api. pour le pipeline
    filename = ti.xcom_pull(task_ids="pipeline_meteo_api.fetch_weather_task", key="filename")

    # Création du chemin S3 avec le dossier "bronze"
    chemin_s3 = f"bronze/{filename}"

    s3 = S3Hook(aws_conn_id="aws_default")
    
    # Envoi direct vers S3
    s3.load_string(
        string_data=json_content,
        key=chemin_s3, # On utilise le nouveau chemin ici !
        bucket_name=Variable.get("S3BucketName"),
        replace=True
    )

def _transform_weather_data(ti):
    """Récupère le JSON depuis S3 bronze, l'aplatit avec json_normalize, sélectionne les clés et génère un CSV."""
    
    # 1. nom du fichier depuis XCom 
    filename = ti.xcom_pull(task_ids="pipeline_meteo_api.fetch_weather_task", key="filename") # ajout de pipeline_meteo_api. pour le pipeline
    
        
    bucket_name = Variable.get("S3BucketName")
    chemin_s3_bronze = f"bronze/{filename}"
    
    print(f"Étape 1 : Lecture du fichier {chemin_s3_bronze} depuis S3...")
    
    # 2. On utilise le S3Hook pour lire le contenu textuel du JSON directement depuis S3
    s3_hook = S3Hook(aws_conn_id="aws_default")
    json_string = s3_hook.read_key(key=chemin_s3_bronze, bucket_name=bucket_name)
    
    # On convertit la chaîne de caractères en dictionnaire Python
    data = json.loads(json_string)
    
    print("Étape 2 : Transformation des données ")
    
    # 3. pd.json_normalize va transformer le dictionnaire en DataFrame 

    df = pd.json_normalize(data)
    
    # 4. Sélection des colonnes spécifiques 
    colonnes_a_garder = [
        'ob_time',
        'pres',
        'wind_spd',
        'wind_dir',
        'wind_cdir_full',
        'temp',              
        'app_temp',          
        'rh',               
        'precip',            
        'snow',              
        'uv',                
        'aqi',               
        'clouds',            
        'weather.description'
    ]
    
    # Sécurité : On ne garde que les colonnes qui existent vraiment dans le JSON reçu
    colonnes_existantes = [col for col in colonnes_a_garder if col in df.columns]
    df_clean = df[colonnes_existantes]
    
    # renommer les colonnes 
    df_clean = df_clean.rename(columns={
        'ob_time': 'observation_time',
        'pres': 'pressure',
        'wind_spd': 'wind_speed',
        'wind_dir': 'wind_dir_angle',
        'wind_cdir_full': 'wind_dir_letter',
        'temp': 'temperature',
        'app_temp': 'apparent_temp',
        'rh': 'humidity',
        'precip': 'precipitation',
        'snow': 'snow',
        'uv': 'uv_index',
        'aqi': 'air_quality_index',
        'clouds': 'cloud_coverage',
        'weather.description': 'description'
    })
    
    print("Étape 3 : Conversion du DataFrame en format CSV...")
    
    # 5. On convertit le DataFrame en texte CSV (en mémoire, sans créer de fichier local)
    # index=False évite d'ajouter une colonne de chiffres inutiles (0, 1, 2...) au début du CSV
    csv_content = df_clean.to_csv(index=False, sep=',') 
    
    # 6. On génère le nom du futur fichier CSV et on pousse le tout dans XCom
    csv_filename = filename.replace('.json', '.csv')
    
    ti.xcom_push(key="csv_content", value=csv_content)
    ti.xcom_push(key="csv_filename", value=csv_filename)
    
    print(f"✅ Transformation terminée avec succès pour le fichier : {csv_filename}")

def _upload_to_s3_gold(ti):
    """Récupère le CSV transformé depuis XCom et l'envoie dans le dossier 'gold' de S3."""
    # 1. On récupère le contenu du CSV et son nouveau nom depuis la tâche de transformation
    csv_content = ti.xcom_pull(task_ids="pipeline_meteo_api.transform_weather_task", key="csv_content") # ajout de pipeline_meteo_api. pour le pipeline
    csv_filename = ti.xcom_pull(task_ids="pipeline_meteo_api.transform_weather_task", key="csv_filename")

    if not csv_content:
        raise ValueError("Le contenu du CSV est introuvable dans XCom.")

    # 2. Création du chemin S3 avec le dossier "gold"
    chemin_s3_gold = f"gold/{csv_filename}"

    s3 = S3Hook(aws_conn_id="aws_default")
    
    # 3. Envoi de la chaîne CSV directement en mémoire vers S3
    s3.load_string(
        string_data=csv_content,
        key=chemin_s3_gold,
        bucket_name=Variable.get("S3BucketName"),
        replace=True
    )
    print(f"✅ Succès : Le fichier nettoyé a été stocké dans S3 Gold : {chemin_s3_gold}")

#-----------

def fetch_velib_data(ti):
    r = requests.get('https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_status.json')
    # On extrait directement la liste des stations
    stations = r.json()['data']['stations']
    
    json_string = json.dumps(stations, indent=4)
    now = datetime.now().strftime(format="%Y_%m_%d_%H_%M_%S")
    filename = f'velib_data_{now}.json'
    
    ti.xcom_push(key="json_content", value=json_string)
    ti.xcom_push(key="filename", value=filename)

def _upload_velib_to_bronze(ti):
    # On cible bien la tâche du groupe Vélib
    json_content = ti.xcom_pull(task_ids="pipeline_velib_api.fetch_velib_task", key="json_content")
    filename = ti.xcom_pull(task_ids="pipeline_velib_api.fetch_velib_task", key="filename")
    chemin_s3 = f"bronze/{filename}"
    s3 = S3Hook(aws_conn_id="aws_default")
    s3.load_string(string_data=json_content, key=chemin_s3, bucket_name=Variable.get("S3BucketName"), replace=True)

def _transform_velib_data(ti):
    import pandas as pd
    import json
    
    filename = ti.xcom_pull(task_ids="pipeline_velib_api.fetch_velib_task", key="filename")
    s3_hook = S3Hook(aws_conn_id="aws_default")
    json_string = s3_hook.read_key(key=f"bronze/{filename}", bucket_name=Variable.get("S3BucketName"))
    
    df = pd.json_normalize(json.loads(json_string))
    
    # Sélection des colonnes
    colonnes_a_garder = ['station_id', 'last_reported', 'numBikesAvailable', 'numDocksAvailable']
    df_clean = df[colonnes_a_garder]
    
    # Renommage
    df_clean = df_clean.rename(columns={
        'numBikesAvailable': 'available_bikes',
        'numDocksAvailable': 'available_docks'
    })
    
    # CONVERSION TIMESTAMP
    # unit='s' indique à Pandas que ce sont des secondes depuis 1970
    df_clean['last_reported'] = pd.to_datetime(df_clean['last_reported'], unit='s')
    
    csv_content = df_clean.to_csv(index=False, sep=',')
    csv_filename = filename.replace('.json', '.csv')
    
    ti.xcom_push(key="csv_content", value=csv_content)
    ti.xcom_push(key="csv_filename", value=csv_filename)

def _upload_velib_to_gold(ti):
    csv_content = ti.xcom_pull(task_ids="pipeline_velib_api.transform_velib_task", key="csv_content")
    csv_filename = ti.xcom_pull(task_ids="pipeline_velib_api.transform_velib_task", key="csv_filename")
    chemin_s3_gold = f"gold/{csv_filename}"
    s3 = S3Hook(aws_conn_id="aws_default")
    s3.load_string(string_data=csv_content, key=chemin_s3_gold, bucket_name=Variable.get("S3BucketName"), replace=True)




with DAG(
    dag_id="airflow_etl_exo",
    default_args=default_args,
    schedule="@daily",
    catchup=False,
    description="DAG ETL complet avec groupes parallèles"
) as dag:
    start = EmptyOperator(task_id="start")

    # ==========================================
    # GROUPE 1 : Ton pipeline actuel (Météo)
    # ==========================================
    with TaskGroup("pipeline_meteo_api", tooltip="Extraction et chargement de la météo") as groupe_meteo:
        
        fetch_task = PythonOperator(
            task_id="fetch_weather_task",
            python_callable=fetch_weather_data
        )

        upload_bronze_task = PythonOperator(
            task_id="upload_bronze_task",
            python_callable=_upload_to_s3
        )

        transform_task = PythonOperator(
            task_id="transform_weather_task",
            python_callable=_transform_weather_data
        )

        upload_gold_task = PythonOperator(
            task_id="upload_gold_task",
            python_callable=_upload_to_s3_gold
        )

        create_table_task = SQLExecuteQueryOperator(
            task_id="create_weather_table",
            conn_id="connexion_postgres",
            sql="""
                    CREATE TABLE IF NOT EXISTS weather_data (
                        id SERIAL PRIMARY KEY,
                        observation_time VARCHAR,
                        pressure FLOAT,
                        wind_speed FLOAT,
                        wind_dir_angle FLOAT,
                        wind_dir_letter VARCHAR,
                        temperature FLOAT,
                        apparent_temp FLOAT,
                        humidity FLOAT,
                        precipitation FLOAT,
                        snow FLOAT,
                        uv_index FLOAT,
                        air_quality_index FLOAT,
                        cloud_coverage FLOAT,
                        description VARCHAR
                    );
                """
        )

        load_to_postgres_task = S3ToPostgresOperator(
                task_id="load_gold_to_postgres",
                s3_bucket="{{ var.value.S3BucketName }}", 
                # On demande EXACTEMENT le task_id de l'étape 3
                s3_key="gold/{{ ti.xcom_pull(task_ids='pipeline_meteo_api.transform_weather_task', key='csv_filename') }}",
                table="weather_data",
                postgres_conn_id="connexion_postgres",
                aws_conn_id="aws_default",
                schema="public",
                target_columns=[
                'observation_time', 'pressure', 'wind_speed', 'wind_dir_angle', 
                'wind_dir_letter', 'temperature', 'apparent_temp', 'humidity', 
                'precipitation', 'snow', 'uv_index', 'air_quality_index', 
                'cloud_coverage', 'description'
            ]
            )

        # L'ordre d'exécution INTERNE au groupe météo
        fetch_task >> upload_bronze_task >> transform_task >> upload_gold_task >> create_table_task >> load_to_postgres_task


    # ==========================================
    # GROUPE 2 :  les vélibs
    # ==========================================
 

    with TaskGroup("pipeline_velib_api", tooltip="Extraction et chargement des Vélibs") as groupe_velib:
        
        fetch_velib = PythonOperator(
            task_id="fetch_velib_task",
            python_callable=fetch_velib_data
        )

        upload_velib_bronze = PythonOperator(
            task_id="upload_bronze_task",
            python_callable=_upload_velib_to_bronze
        )

        transform_velib = PythonOperator(
            task_id="transform_velib_task",
            python_callable=_transform_velib_data
        )

        upload_velib_gold = PythonOperator(
            task_id="upload_gold_task",
            python_callable=_upload_velib_to_gold
        )

        create_velib_table = SQLExecuteQueryOperator(
            task_id="create_velib_table",
            conn_id="connexion_postgres",
            sql="""
                CREATE TABLE IF NOT EXISTS station_status (
                    id SERIAL PRIMARY KEY,
                    station_id VARCHAR,
                    last_reported TIMESTAMP,
                    available_bikes INTEGER,
                    available_docks INTEGER
                );
            """
        )

        load_velib_to_postgres = S3ToPostgresOperator(
            task_id="load_velib_gold_to_postgres",
            s3_bucket="{{ var.value.S3BucketName }}", 
            s3_key="gold/{{ ti.xcom_pull(task_ids='pipeline_velib_api.transform_velib_task', key='csv_filename') }}",
            table="station_status",
            postgres_conn_id="connexion_postgres",
            aws_conn_id="aws_default",
            schema="public",
            # On précise les colonnes pour la table Vélib !
            target_columns=['station_id', 'last_reported', 'available_bikes', 'available_docks']
        )

        fetch_velib >> upload_velib_bronze >> transform_velib >> upload_velib_gold >> create_velib_table >> load_velib_to_postgres


    end = EmptyOperator(task_id="end")
    
    start >> [groupe_meteo, groupe_velib] >> end