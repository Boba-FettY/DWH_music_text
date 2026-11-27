from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.models import Variable

import requests
from datetime import datetime
from time import sleep
import pandas as pd
import json
import io

OWNER = "JMAKQ"
DAG_ID = "releases_sync_dag"

LAYER = "sync"

SOURCE = "itunes"

POSTGRES_CONN_ID = 'postgres_dwh'
SILO_BUCKET_NAME = 'prod'
SILO_CONN_ID = 'silo_s3_conn'

ARTIST_ID = Variable.get('api_itunes_key')


def extract_artist_album_names():
    
    albums_response = requests.get("https://itunes.apple.com/lookup", params={
        'id': ARTIST_ID,
        'entity': 'album',
        'limit': 200,
        'sort': 'recent'
    })
    
    object_key = f'{LAYER}/raw/{SOURCE}/releases/{ARTIST_ID}.json'

    s3_hook = S3Hook(aws_conn_id=SILO_CONN_ID)
    
    s3_hook.load_bytes(
        bytes_data=albums_response.content,
        key=object_key,
        bucket_name=SILO_BUCKET_NAME,
        replace=True
    )

def transform_artist_album_names():
    
    s3_hook = S3Hook(aws_conn_id=SILO_CONN_ID)
    read_key = f'{LAYER}/raw/{SOURCE}/releases/{ARTIST_ID}.json'
    
    data_raw = s3_hook.read_key(
        key=read_key,
        bucket_name=SILO_BUCKET_NAME
    )

    albums_data = json.loads(data_raw)
        
    albums = []
    
    for item in albums_data['results']:
        
        if item.get('wrapperType') != 'collection':
            continue
        
        stop_flags = ['remix', 'live']
        
        if all(x not in item.get('collectionName').lower() for x in stop_flags):
            
            name = item.get('collectionName')
            if name.endswith(' - Single'):
                realese_type = 'Single'
                name = name[:-9]
            elif name.endswith(' - EP'):
                realese_type = 'EP'
                name = name[:-5]
            else:
                realese_type = 'Album'
                
            albums.append({
                'release_name': name,
                'genre': item.get('primaryGenreName'),
                'track_count': item.get('trackCount'),
                'release_date': item.get('releaseDate')[:10],
                'release_type': realese_type,
                'release_api_id': item.get('collectionId')
            })
            

    albums_sorted = sorted(albums, key=lambda x: x['release_date'], reverse=True)
    data_frame = pd.DataFrame(albums_sorted)
    

    csv_buffer = io.StringIO()
    data_frame.to_csv(csv_buffer, index=False)
    write_key = f'{LAYER}/stage/{SOURCE}/releases/{ARTIST_ID}.csv'
    
    s3_hook.load_string(
        string_data=csv_buffer.getvalue(),
        key=write_key,
        bucket_name=SILO_BUCKET_NAME,
        replace=True,
    )
    

def load_to_postgres_artist_album_names():
    
    s3_hook = S3Hook(aws_conn_id=SILO_CONN_ID)
    read_key = f'{LAYER}/stage/{SOURCE}/releases/{ARTIST_ID}.csv'
    

    csv_string = s3_hook.read_key(key=read_key, bucket_name=SILO_BUCKET_NAME)

    pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    conn = pg_hook.get_conn()
    cur = conn.cursor()

    cur.copy_expert(
        sql="""
            COPY dwh.releases (
                release_name,
                genre,
                track_count,
                release_date,
                release_type,
                release_api_id
            ) FROM STDIN WITH CSV HEADER DELIMITER AS ','
        """,
        file=io.StringIO(csv_string)
    )
    
    conn.commit()
    
    cur.close()
    conn.close()


with DAG(
    dag_id=DAG_ID,
    max_active_runs=1,
) as dag:
    
    extract_task = PythonOperator(
        task_id='extract_api_task',
        python_callable=extract_artist_album_names,
    )
    
    transform_task = PythonOperator(
        task_id='transform_s3_json_task',
        python_callable=transform_artist_album_names,
    )
    
    load_task = PythonOperator(
            task_id='load_to_postgres_task',
            python_callable=load_to_postgres_artist_album_names,
        )
    
    extract_task >> transform_task >> load_task
