import pendulum
import pandas as pd
import pyreadr
from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
import os
import logging
import requests
import shutil

# Definición de URLs y rutas
ENCAVI_URL = "https://datos.gob.cl/dataset/a20dc607-3319-45ce-8a31-0aa9ed851d2a/resource/8d5a5158-a298-4a48-a24c-68e911f1e95d/download/20250808_encavi_data.rdata"
ENSSEX_URL = "https://datos.gob.cl/dataset/c6983439-49f6-4e71-85fe-e8de6e73dae0/resource/ed81f50c-1c7d-43d9-9083-dfc161e0cd66/download/20241205_enssex_data.rdata"

# Rutas de almacenamiento temporal y final
DOWNLOAD_PATH = "/tmp/data/"
ENCAVI_RDATA_PATH = os.path.join(DOWNLOAD_PATH, "encavi_data.rdata")
ENSSEX_RDATA_PATH = os.path.join(DOWNLOAD_PATH, "enssex_data.rdata")
ENCAVI_CLEAN_PATH = os.path.join(DOWNLOAD_PATH, "encavi_clean_{{ ds }}.csv")
ENSSEX_CLEAN_PATH = os.path.join(DOWNLOAD_PATH, "enssex_clean_{{ ds }}.csv")
MERGED_DATA_PATH = os.path.join(DOWNLOAD_PATH, "dataset_final_{{ ds }}.csv")
# Nueva ruta de destino para que el archivo sea accesible
FINAL_OUTPUT_PATH = os.path.join(os.environ['AIRFLOW_HOME'], "dags", "output", "dataset_final_{{ ds }}.csv")

# Columnas seleccionadas para el análisis (ajusta estas listas según tus datos)
COLUMNAS_ENCAVI = [
    "region",
    "nom_comuna",
    "p2_3", # Nivel socioeconómico
    "sexo",
    "edad",
    "p1_1", # Nivel de educación
    "p2_2_9", # Salud autopercibida
    "p5_17", #habito de fumar
    "p5_16_1", #expuesto a humo de tabaco
    "p5_20", #toma alcohol
    "p5_22", #habito de tomar alcohol
    "p4_6_1_a", #hipertension
    "p4_6_1_b", #diabetes
    "p4_6_1_c", #acv
    "p4_6_1_d", #enfermedad pulmonar
    "p4_6_1_e", #daño al higado
    "p4_6_1_i", #enfermedad renal
    "p4_6_1_k", #enfermedad articulaciones
    "p4_6_1_l", #enfermedad digestiva
    "p4_6_1_m", #enfermedad cardiaca
    "p4_6_1_r", #ataque cardiaco
    "p2_6_1", #enfermedad diagnosticada por medico
    "p2_6_2", #problema de salud con 6 o mas meses
    "p2_8", #alguna fractura o esguince en 12 meses
    "p2_9_1", #tuvo alguna lesion en 12 meses
    "p2_9_2", #tuvo algun accidente en 12 meses
    "p6_1", #tuvo algun accidente en 6 meses
    "p6_3", #tuvo algun accidente de transito en 6 meses
    "p7_1", #ocupacion trabajo o actividad
    "p7_21_1", #trabaja en suelos inestables
    "p7_21_3", #trabaja con maquinaria peligrosa
    "p7_21_5", #trabaja con radiacion
    "p7_21_6", #trabaja con sustancias quimicas
    "p8_11_2", #vivienda contaminacion de aire
    "p8_11_3", #vivienda contaminacion de agua
    "p8_11_4", #vivienda contaminacion del suelo
    "p10_1", #fuente de agua potable
    "p10_4_o2", #deficiencia en el agua
    "sum_comidas", #comidas en el dia
    "valor_ipaq", #actividad fisica
    "discapacidad", #tiene discapacidad
    # Agrega aquí otras variables relevantes de ENCAVI
]

COLUMNAS_ENSSEX = [
    "region",
    "comuna",
    "p1", # Estado de salud
    "p2", # Enfermedades crónicas
    # Agrega aquí otras variables relevantes de ENSSEX
]

# Diccionario de mapeo
MAPEO_SALUD_AUTOPERCIBIDA = {
    1:"Muy mal",
    2:"Mal",
    3:"Menos que regular",
    4:"Regular",
    5:"Mas que regular",
    6:"Bien",
    7:"Muy bien",
    8:"No sabe",
    9:"No responde"
}
MAPEO_NIVEL_SOCIOECONOMICO = {
    1:"Buena",
    2:"intermedia",
    3:"Mala",
    8:"No sabe",
    9:"No responde"
}
MAPEO_SEXO = {
    1: "Masculino",
    2: "Femenino"
}
MAPEO_REGION = {
    1:"Tarapacá",
    2:"Antofagasta",
    3:"Atacama",
    4:"Coquimbo",
    5:"Valparaíso",
    6:"O'Higgins",
    7:"Maule",
    8:"Biobío",
    9:"La Araucanía",
    10:"Los Lagos",
    11:"Aysén",
    12:"Magallanes",
    13:"Metropolitana",
    14:"Los Ríos",
    15:"Arica",
    16:"Ñuble",
}

MAPEO_FUMADOR = {
    1:"Si",
    2:"No fuma hace menos 6 meses",
    3:"No fuma hace mas 6 meses",
    4:"No, nunca",
    8:"No sabe",
    9:"No responde",
}

default_args = {
    'owner': 'Cristian',
    'start_date': pendulum.datetime(2023, 1, 1, tz="UTC"),
    'retries': 1,
    'retry_delay': pendulum.duration(minutes=2),
    'email_on_failure': False,
    'depends_on_past': False,
}

# Tarea 1: Descargar los archivos RData
def download_rdata_files():
    logging.info("[INFO] Iniciando la descarga de los archivos RData.")
    os.makedirs(DOWNLOAD_PATH, exist_ok=True)

    try:
        r_encavi = requests.get(ENCAVI_URL)
        r_encavi.raise_for_status()
        with open(ENCAVI_RDATA_PATH, "wb") as f:
            f.write(r_encavi.content)
        logging.info(f"Descarga de ENCAVI completada.")

        r_enssex = requests.get(ENSSEX_URL)
        r_enssex.raise_for_status()
        with open(ENSSEX_RDATA_PATH, "wb") as f:
            f.write(r_enssex.content)
        logging.info(f"Descarga de ENSSEX completada.")

    except requests.exceptions.RequestException as e:
        logging.error(f"[ERROR] Error durante la descarga: {e}")
        raise e

# Tarea 2: Limpiar y seleccionar columnas de ENCAVI
def clean_encavi_data(input_path, output_path):
    logging.info("[INFO] Limpiando el dataset de ENCAVI.")

    # Leer el archivo RData, asumiendo que la clave del diccionario es 'encavi_data'
    df_encavi_raw = pyreadr.read_r(input_path)['encavi2']

    # Selección de columnas
    df_encavi = df_encavi_raw[COLUMNAS_ENCAVI]

    df_encavi = df_encavi.rename(columns={
        "nom_comuna": "comuna",
        "p2_3": "nivel_socioeconomico",
        "p1_1":"nivel_educacion",  #revisar eso
        "p2_2_9":"salud_autopercibida",
        "p5_17":"es_fumador", #habito de fumar
        "p2_6_1":"tiene_enfermedad_diagnosticada", #enfermedad diagnosticada por medico
        "p2_6_2":"problema_salud_con_mas_6meses", #problema de salud con 6 o mas meses
        "p2_8":"fractura_en_ultimo_12meses", #alguna fractura o esguince en 12 meses
        "p2_9_1":"lesion_en_ultimo_12meses", #tuvo alguna lesion en 12 meses
        "p2_9_2":"accidente_en_ultimo_12meses",
    })

    df_encavi['sexo'] = df_encavi['sexo'].replace(MAPEO_SEXO)
    df_encavi['region'] = df_encavi['region'].replace(MAPEO_REGION)
    df_encavi['nivel_socioeconomico'] = df_encavi['nivel_socioeconomico'].replace(MAPEO_NIVEL_SOCIOECONOMICO)
    df_encavi['salud_autopercibida'] = df_encavi['salud_autopercibida'].replace(MAPEO_SALUD_AUTOPERCIBIDA)
    df_encavi['es_fumador'] = df_encavi['es_fumador'].replace(MAPEO_FUMADOR)

    # Limpieza de datos (reemplazar '-99' por NaN)
    df_encavi = df_encavi.replace({-99: pd.NA})

    # Guardar el archivo limpio en una ruta temporal
    df_encavi.to_csv(output_path, index=False)
    logging.info(f"Dataset de ENCAVI limpio y guardado en: {output_path}")

# Tarea 3: Limpiar y seleccionar columnas de ENSSEX (en paralelo)
def clean_enssex_data(input_path, output_path):
    logging.info("[INFO] Limpiando el dataset de ENSSEX.")

    # Leer el archivo RData, asumiendo que la clave del diccionario es 'enssex_data'
    df_enssex_raw = pyreadr.read_r(input_path)['enssex4']

    # Selección de columnas
    df_enssex = df_enssex_raw[COLUMNAS_ENSSEX]

    # Renombrar columna 'comuna' en ENSSEX para que coincida con ENCAVI
    df_enssex = df_enssex.rename(columns={
        "p1": "estado_salud",
        "p2":"enfermedades_cronicas"
    })

    # Limpieza de datos (reemplazar '-99' por NaN)
    df_enssex = df_enssex.replace({-99: pd.NA})

    # Guardar el archivo limpio en una ruta temporal
    df_enssex.to_csv(output_path, index=False)
    logging.info(f"Dataset de ENSSEX limpio y guardado en: {output_path}")

# Tarea 4: Fusionar los datasets limpios
def merge_data(encavi_path, enssex_path, output_path):
    logging.info("[INFO] Fusionando los datasets limpios.")

    # Cargar los datasets limpios desde las rutas temporales
    df_encavi = pd.read_csv(encavi_path)
    df_enssex = pd.read_csv(enssex_path)

    # Fusión de los datasets por 'region'
    merged_df = pd.merge(df_encavi, df_enssex, on="comuna", how="inner")

    logging.info(f"Datasets fusionados. El dataset final tiene {merged_df.shape[0]} filas y {merged_df.shape[1]} columnas.")

    # Guardar el dataset final
    merged_df.to_csv(output_path, index=False)
    logging.info(f"Dataset final guardado en: {output_path}")

# Tarea 5: Mover el archivo final a una ubicación accesible
def move_final_dataset(source_path, destination_path):
    logging.info("[INFO] Moviendo el archivo final a la ubicación accesible.")
    try:
        os.makedirs(os.path.dirname(destination_path), exist_ok=True)
        shutil.move(source_path, destination_path)
        logging.info(f"Archivo movido de {source_path} a {destination_path}")
    except FileNotFoundError as e:
        logging.error(f"[ERROR] No se encontró el archivo para mover: {e}")
        raise e

# Definición del DAG
with DAG(
        dag_id='etl_salud_paralelo',
        description='DAG que descarga y procesa datasets en paralelo para su fusion final.',
        default_args=default_args,
        schedule=None,
        catchup=False,
        tags=['etl', 'salud', 'paralelo']
) as dag:

    download_task = PythonOperator(
        task_id='download_rdata_files',
        python_callable=download_rdata_files,
    )

    clean_encavi_task = PythonOperator(
        task_id='clean_encavi_data',
        python_callable=clean_encavi_data,
        op_kwargs={
            'input_path': ENCAVI_RDATA_PATH,
            'output_path': ENCAVI_CLEAN_PATH
        }
    )

    clean_enssex_task = PythonOperator(
        task_id='clean_enssex_data',
        python_callable=clean_enssex_data,
        op_kwargs={
            'input_path': ENSSEX_RDATA_PATH,
            'output_path': ENSSEX_CLEAN_PATH
        }
    )

    merge_task = PythonOperator(
        task_id='merge_data',
        python_callable=merge_data,
        op_kwargs={
            'encavi_path': ENCAVI_CLEAN_PATH,
            'enssex_path': ENSSEX_CLEAN_PATH,
            'output_path': MERGED_DATA_PATH
        }
    )

    move_file_task = PythonOperator(
        task_id='move_final_dataset',
        python_callable=move_final_dataset,
        op_kwargs={
            'source_path': MERGED_DATA_PATH,
            'destination_path': FINAL_OUTPUT_PATH
        }
    )

    # Definición del flujo del DAG:
    download_task >> [clean_encavi_task, clean_enssex_task] >> merge_task