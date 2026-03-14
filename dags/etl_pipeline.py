from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import requests
import pandas as pd

def extract():
    url = "https://jsonplaceholder.typicode.com/posts"
    data = requests.get(url).json()
    df = pd.DataFrame(data)
    df.to_csv("/tmp/raw_data.csv", index=False)

def transform():
    df = pd.read_csv("/tmp/raw_data.csv")
    df = df[['id','userId','title']]
    df.columns = ['post_id','user_id','title']
    df.to_csv("/tmp/transformed_data.csv", index=False)

def load():
    import psycopg2
    conn = psycopg2.connect("dbname=etl_db user=postgres")
    cur = conn.cursor()

    df = pd.read_csv("/tmp/transformed_data.csv")

    cur.execute("""
    CREATE TABLE IF NOT EXISTS posts(
        post_id INT,
        user_id INT,
        title TEXT
    )
    """)

    for _,row in df.iterrows():
        cur.execute(
        "INSERT INTO posts VALUES(%s,%s,%s)",
        (row.post_id,row.user_id,row.title)
        )

    conn.commit()
    cur.close()
    conn.close()

default_args = {
    "start_date": datetime(2024,1,1)
}

dag = DAG(
    "etl_pipeline",
    default_args=default_args,
    schedule_interval="@daily",
    catchup=False
)

extract_task = PythonOperator(
    task_id="extract",
    python_callable=extract,
    dag=dag
)

transform_task = PythonOperator(
    task_id="transform",
    python_callable=transform,
    dag=dag
)

load_task = PythonOperator(
    task_id="load",
    python_callable=load,
    dag=dag
)

extract_task >> transform_task >> load_task
