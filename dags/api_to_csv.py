import requests
import pandas as pd
import os
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils import timezone
from datetime import timedelta

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Task 1: Extract data from API
def extract_api_data(ti, **kwargs):
    """
    Fetch data from a public API and push it to XCom.
    """
    url = "https://jsonplaceholder.typicode.com/users"
    response = requests.get(url)
    response.raise_for_status()
    data = response.json()
    ti.xcom_push(key='api_data', value=data)
    print(f"Extracted {len(data)} records from the API.")

# Task 2: Save API data to CSV
def save_to_csv(ti, ds, **kwargs):
    """
    Pull data from XCom, convert to DataFrame, and save as CSV.
    """
    api_data = ti.xcom_pull(task_ids='extract_data_task', key='api_data')
    
    if not api_data:
        print("No data received from API task.")
        return

    df = pd.DataFrame(api_data)
    output_dir = "/opt/airflow/dags/csv_output"
    os.makedirs(output_dir, exist_ok=True)
    file_path = os.path.join(output_dir, f"users_data_{ds}.csv")
    
    df.to_csv(file_path, index=False)
    print(f"Data successfully saved to {file_path}")

# Define the DAG
with DAG(
    'api_to_csv_pipeline',
    default_args=default_args,
    description='A simple ETL pipeline to fetch API data and create a CSV file',
    schedule=timedelta(days=1),       # Runs daily
    start_date=timezone.utcnow() - timedelta(days=1),
    catchup=False,
    tags=['api', 'csv', 'etl'],
) as dag:

    # Extract task
    extract_task = PythonOperator(
        task_id='extract_data_task',
        python_callable=extract_api_data,
    )

    # Save CSV task
    save_csv_task = PythonOperator(
        task_id='save_csv_task',
        python_callable=save_to_csv,
    )

    # Set task dependencies
    extract_task >> save_csv_task
