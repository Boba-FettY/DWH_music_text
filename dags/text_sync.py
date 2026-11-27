from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.decorators import task, task_group
from airflow.models import Variable

import requests
from datetime import datetime
import time
import pandas as pd
import json
import io
from lyricsgenius import Genius

OWNER = "JMAKQ"
DAG_ID = "text_sync_dag"

LAYER = "sync"

SOURCE = "genius"

POSTGRES_CONN_ID = 'postgres_dwh'
SILO_BUCKET_NAME = 'prod'
SILO_CONN_ID = 'silo_s3_conn'
BATCH_SIZE = 3

GENIUS_TOKEN = Variable.get('api_genius_key')
ARTIST_NAME = Variable.get('artist_name')

SEARCH_URL = "https://itunes.apple.com/lookup"

@task
def get_track_batches():
    
    pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    sql = 'SELECT track_api_id, track_name FROM dwh.tracks LIMIT 8'
    records = pg_hook.get_records(sql=sql)
    ids = [r for r in records]
    return [ids[i:i + BATCH_SIZE] for i in range(0, len(ids), BATCH_SIZE)]


@task(pool="sync_genius_api_pool")
def extract_raw_json_text(tracks):
    
    s3_hook = S3Hook(aws_conn_id=SILO_CONN_ID)
    genius = Genius(GENIUS_TOKEN)
    
    for track in tracks:
        track_name = track[1]
        track_id = track[0]
        song = genius.search_song(track_name, ARTIST_NAME)
        if song:
            text = song.lyrics
        else:
            text = 'У данного трека нет текста'
    
        write_key = f'{LAYER}/raw/{SOURCE}/tracks/{track_id}.txt'
        s3_hook.load_bytes(
                    bytes_data=text.encode('utf-8'),
                    key=write_key,
                    bucket_name=SILO_BUCKET_NAME,
                    replace=True
                )
@task
def transform_track_texts(release_ids):
    
    s3_hook = S3Hook(aws_conn_id=SILO_CONN_ID)
    
    tracks = []
    
    for release in release_ids:
        release_id = release[0]
        release_api_id = release[1]
        
        read_key = f'{LAYER}/raw/{SOURCE}/tracks/{release_api_id}.txt'
    

        data = s3_hook.read_key(
        key=read_key,
        bucket_name=SILO_BUCKET_NAME
        )

        albums_data = json.loads(data)
    
        for item in albums_data['results']:
            
            if item.get('wrapperType') != 'track':
                continue
            
            stop_flags = ['remix', 'live']
            
            if all(x not in item.get('collectionName').lower() for x in stop_flags):
                    
                tracks.append({
                    'release_id': release_id,
                    'track_name': item.get('trackName'),
                    'track_number': item.get('trackNumber'),
                    'duration': item.get('trackTimeMillis'),
                    'track_api_id': item.get('trackId')
                })
    
    data_frame = pd.DataFrame(tracks)

    csv_buffer = io.StringIO()
    data_frame.to_csv(csv_buffer, index=False)
    write_key = f'{LAYER}/stage/{SOURCE}/tracks/{release_ids[0][1]}.csv'
    
    s3_hook.load_string(
        string_data=csv_buffer.getvalue(),
        key=write_key,
        bucket_name=SILO_BUCKET_NAME,
        replace=True,
    )
    
    return write_key

@task
def load_to_postgres_track_texts(read_key, **context):
    
    s3_hook = S3Hook(aws_conn_id=SILO_CONN_ID)

    csv_string = s3_hook.read_key(key=read_key, bucket_name=SILO_BUCKET_NAME)

    pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    conn = pg_hook.get_conn()
    cur = conn.cursor()

    cur.copy_expert(
        sql="""
            COPY dwh.tracks (
                release_id,
                track_name,
                track_number,
                duration,
                track_api_id
            ) FROM STDIN WITH CSV HEADER DELIMITER AS ','
        """,
        file=io.StringIO(csv_string)
    )
    
    conn.commit()
    cur.close()
    conn.close()
    
@task_group
def etl_per_batch(batch):

    extracted = extract_raw_json_text(batch)

    # transformed_key = transform_track_texts(extracted)
    
    # load_to_postgres_track_texts(transformed_key)

with DAG(
    dag_id=DAG_ID,
    max_active_runs=1,
) as dag:

    batches = get_track_batches()

    etl_per_batch.expand(batch=batches)
    