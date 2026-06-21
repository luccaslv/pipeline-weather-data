from datetime import datetime, timedelta
from airflow.decorators import dag, task
from pathlib import Path
import sys
import os
import time
import psutil

sys.path.insert(0, '/opt/airflow/src')

from extract_data import extract_weather_data
from load_data import load_weather_data, load_execution_metrics
from transform_data import data_transformations
from dotenv import load_dotenv

env_path = Path(__file__).resolve().parent.parent / 'config' / '.env'
load_dotenv(env_path)

API_KEY = os.getenv('API_KEY')

CITIES = {
    'sao_paulo':            'Sao Paulo,BR',
    'rio_de_janeiro':       'Rio de Janeiro,BR',
    'belo_horizonte':       'Belo Horizonte,BR',
    'brasilia':             'Brasilia,BR',
    'salvador':             'Salvador,BR',
    'fortaleza':            'Fortaleza,BR',
    'curitiba':             'Curitiba,BR',
    'manaus':               'Manaus,BR',
    'recife':               'Recife,BR',
    'porto_alegre':         'Porto Alegre,BR',
    'belem':                'Belem,BR',
    'goiania':              'Goiania,BR',
    'florianopolis':        'Florianopolis,BR',
    'maceio':               'Maceio,BR',
    'natal':                'Natal,BR',
    'teresina':             'Teresina,BR',
    'campo_grande':         'Campo Grande,BR',
    'joao_pessoa':          'Joao Pessoa,BR',
    'sao_luis':             'Sao Luis,BR',
    'cuiaba':               'Cuiaba,BR',
    'aracaju':              'Aracaju,BR',
    'porto_velho':          'Porto Velho,BR',
    'macapa':               'Macapa,BR',
    'boa_vista':            'Boa Vista,BR',
    'palmas':               'Palmas,BR',
    'rio_branco':           'Rio Branco,BR',
    'vitoria':              'Vitoria,BR',
    'santos':               'Santos,BR',
    'campinas':             'Campinas,BR',
    'sorocaba':             'Sorocaba,BR',
    'ribeirao_preto':       'Ribeirao Preto,BR',
    'sao_jose_dos_campos':  'Sao Jose dos Campos,BR',
    'uberlandia':           'Uberlandia,BR',
    'juiz_de_fora':         'Juiz de Fora,BR',
    'contagem':             'Contagem,BR',
    'londrina':             'Londrina,BR',
    'maringa':              'Maringa,BR',
    'caxias_do_sul':        'Caxias do Sul,BR',
    'pelotas':              'Pelotas,BR',
    'joinville':            'Joinville,BR',
    'blumenau':             'Blumenau,BR',
    'feira_de_santana':     'Feira de Santana,BR',
    'ilheus':               'Ilheus,BR',
    'petrolina':            'Petrolina,BR',
    'caruaru':              'Caruaru,BR',
    'mossoro':              'Mossoro,BR',
    'imperatriz':           'Imperatriz,BR',
    'maraba':               'Maraba,BR',
    'santarem':             'Santarem,BR',
    'foz_do_iguacu':        'Foz do Iguacu,BR',
    'uberaba':              'Uberaba,BR',
}

DATA_DIR = '/opt/airflow/data'

@dag(
    dag_id='weather_pipeline',
    default_args={
        'owner': 'airflow',
        'depends_on_past': False,
        'retries': 2,
        'retry_delay': timedelta(minutes=5)
    },
    description='Pipeline ETL - Clima BR (20 cities) | stress test',
    schedule='*/15 * * * *',
    start_date=datetime(2026, 2, 7),
    catchup=False,
    tags=['weather', 'etl', 'clima', 'stress-test']
)
def weather_pipeline():

    @task
    def extract() -> list[dict]:
        import logging
        process = psutil.Process(os.getpid())
        task_start = time.time()
        metrics = []

        for slug, city in CITIES.items():
            url = (
                f'https://api.openweathermap.org/data/2.5/weather'
                f'?q={city}&units=metric&appid={API_KEY}'
            )
            result = extract_weather_data(url, city_slug=slug, data_dir=DATA_DIR)
            if result:
                metrics.append(result)

        task_elapsed = time.time() - task_start
        mem_total = process.memory_info().rss / 1024 / 1024
        logging.info(f'\n[EXTRACT] {len(metrics)}/{len(CITIES)} cities extracted in {task_elapsed:.2f}s | mem: {mem_total:.1f}MB')
        return metrics

    @task
    def transform(extract_metrics: list[dict]) -> list[dict]:
        import pandas as pd
        import logging

        process = psutil.Process(os.getpid())
        task_start = time.time()
        dfs = []

        for slug in CITIES.keys():
            path = Path(DATA_DIR) / f'weather_{slug}.json'
            if not path.exists():
                logging.warning(f'[TRANSFORM] file not found, skipping: {path}')
                continue
            df = data_transformations(path)
            dfs.append(df)

        if not dfs:
            raise ValueError('No city files found for transformation')

        df_all = pd.concat(dfs, ignore_index=True)
        df_all.to_parquet(f'{DATA_DIR}/temp_data.parquet', index=False)

        task_elapsed = time.time() - task_start
        mem_total = process.memory_info().rss / 1024 / 1024
        logging.info(f'\n[TRANSFORM] {len(dfs)} cities | {len(df_all)} rows | {task_elapsed:.2f}s | mem: {mem_total:.1f}MB')

        transform_time_per_city = task_elapsed / max(len(dfs), 1)
        for m in extract_metrics:
            m['transform_elapsed_s'] = round(transform_time_per_city, 4)
            m['rows_transformed'] = len(df_all)

        return extract_metrics

    @task 
    def load(transform_metrics: list[dict]):
        import pandas as pd
        import logging

        process = psutil.Process(os.getpid())
        task_start = time.time()

        df = pd.read_parquet(f'{DATA_DIR}/temp_data.parquet')
        load_weather_data('sp_weather', df)

        task_elapsed = time.time() - task_start
        mem_total = process.memory_info().rss / 1024 / 1024
        cpu_percent = psutil.cpu_percent(interval=1)

        for m in transform_metrics:
            m['load_elapsed_s'] = round(task_elapsed, 4)
            m['total_pipeline_elapsed_s'] = round(
                m.get('extract_elapsed_s', 0) + m.get('transform_elapsed_s', 0) + task_elapsed, 4
            )
            m['cpu_percent'] = cpu_percent
            m['mem_load_mb'] = round(mem_total, 2)

        load_execution_metrics(transform_metrics)
        logging.info(f'\n[LOAD] {len(df)} rows loaded in {task_elapsed:.2f}s | CPU: {cpu_percent}% | mem: {mem_total:.1f}MB')

    extract_metrics = extract()
    transform_metrics = transform(extract_metrics)
    load(transform_metrics)

weather_pipeline()