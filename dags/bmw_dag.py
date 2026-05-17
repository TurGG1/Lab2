import pandas as pd
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from hooks.cars_hook import CarsHook
import json
import os

AIRFLOW_HOME = "/opt/airflow"

def fetch_cars_data():
    """Task 1: Получение данных из Cars API"""
    print("="*50)
    print("FETCHING DATA FROM CARS API")
    print("="*50)
    
    hook = CarsHook(conn_id='cars_api')
    data = hook.get_all_cars()
    
    output_path = f"{AIRFLOW_HOME}/data/raw_cars.json"
    with open(output_path, 'w') as f:
        json.dump(data, f)
    
    print(f"Fetched {len(data)} records")
    print(f"Saved to {output_path}")
    return len(data)

def preprocess_cars_data():
    """Task 2: Предобработка данных"""
    print("="*50)
    print("PREPROCESSING DATA")
    print("="*50)
    
    input_path = f"{AIRFLOW_HOME}/data/raw_cars.json"
    with open(input_path, 'r') as f:
        data = json.load(f)
    
    df = pd.DataFrame(data)
    print(f"Initial shape: {df.shape}")
    
    # Удаление дубликатов
    initial_len = len(df)
    df = df.drop_duplicates()
    print(f"Removed {initial_len - len(df)} duplicates")
    
    # Удаление пропусков
    initial_len = len(df)
    df = df.dropna()
    print(f"Removed {initial_len - len(df)} rows with null values")
    
    # Преобразование категориальных признаков в числовые
    cat_columns = ['Region', 'Model']
    
    from sklearn.preprocessing import OrdinalEncoder
    ordinal = OrdinalEncoder()
    ordinal.fit(df[cat_columns])
    Ordinal_encoded = ordinal.transform(df[cat_columns])
    df_ordinal = pd.DataFrame(Ordinal_encoded, columns=cat_columns)
    df[cat_columns] = df_ordinal[cat_columns]
    
    output_path = f"{AIRFLOW_HOME}/data/bmw_clear.csv"
    df.to_csv(output_path, index=False)
    
    print(f"Final shape: {df.shape}")
    print(f"Saved to {output_path}")
    
    return len(df)

default_args = {
    'owner': 'student',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

dag = DAG(
    dag_id="bmw_microservice_pipeline",
    default_args=default_args,
    description='Парсинг данных из Cars API и предобработка',
    schedule_interval=timedelta(minutes=5),
    start_date=datetime(2025, 2, 3),
    catchup=False,
    tags=['bmw', 'api', 'parsing'],
)

fetch_task = PythonOperator(
    task_id="fetch_cars_data",
    python_callable=fetch_cars_data,
    dag=dag
)

preprocess_task = PythonOperator(
    task_id="preprocess_cars_data",
    python_callable=preprocess_cars_data,
    dag=dag
)

fetch_task >> preprocess_task



