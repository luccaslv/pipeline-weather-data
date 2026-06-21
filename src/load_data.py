from sqlalchemy import create_engine
from urllib.parse import quote_plus
import os
from pathlib import Path
import pandas as pd
from dotenv import load_dotenv

import logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

env_path = Path(__file__).resolve().parent.parent / 'config' / '.env'
load_dotenv(env_path)

user = os.getenv('user')
password = os.getenv('password')
database = os.getenv('database')
host = 'postgres'

def get_engine():
    logging.info(f'connecting to {host}:5432/{database}')
    return create_engine(
        f'postgresql+psycopg2://{user}:{quote_plus(password)}@{host}:5432/{database}'
    )
    
engine = get_engine()

def load_weather_data(table_name: str, df: pd.DataFrame):
    df.to_sql(
        name=table_name,
        con=engine,
        if_exists='append',
        index=False
    )
    logging.info(f'✅ {len(df)} row(s) loaded into \'{table_name}\'')

    df_check = pd.read_sql(f'SELECT COUNT(*) as total FROM {table_name}', con=engine)
    logging.info(f'Total records in table: {df_check["total"].iloc[0]}\n')

def load_execution_metrics(metrics: list[dict]):
    if not metrics:
        logging.warning('No metrics to save')
        return

    df_metrics = pd.DataFrame(metrics)
    df_metrics.to_sql(
        name='pipeline_execution_metrics',
        con=engine,
        if_exists='append',
        index=False
    )
    logging.info(f'✅ {len(df_metrics)} metric(s) saved into \'pipeline_execution_metrics\'')