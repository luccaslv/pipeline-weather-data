import pandas as pd
from pathlib import Path
import json
import time
import psutil
import os

import logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

columns_names_to_drop = ['weather', 'weather_icon', 'sys.type']
columns_names_to_rename = {
    "base": "base",
    "visibility": "visibility",
    "dt": "datetime",
    "timezone": "timezone",
    "id": "city_id", 
    "name": "city_name",
    "cod": "code",
    "coord.lon": "longitude",
    "coord.lat": "latitude",
    "main.temp": "temperature",
    "main.feels_like": "feels_like",
    "main.temp_min": "temp_min",
    "main.temp_max": "temp_max",
    "main.pressure": "pressure",
    "main.humidity": "humidity",
    "main.sea_level": "sea_level",
    "main.grnd_level": "grnd_level",
    "wind.speed": "wind_speed",
    "wind.deg": "wind_deg",
    "wind.gust": "wind_gust",
    "clouds.all": "clouds",
    "rain.1h": "rain_1h", 
    "sys.type": "sys_type",                 
    "sys.id": "sys_id",                
    "sys.country": "country",                
    "sys.sunrise": "sunrise",                
    "sys.sunset": "sunset",
}
columns_to_normalize_datetime = ['datetime', 'sunrise', 'sunset']

def create_dataframe(path_name: Path) -> pd.DataFrame:
    logging.info(f'creating DataFrame from {path_name.name}..')
    
    if not path_name.exists():
        raise FileNotFoundError(f'File not found: {path_name}')
    
    with open(path_name) as f:
        data = json.load(f)
        
    df = pd.json_normalize(data)
    logging.info(f'\n DataFrame created with {len(df)} row(s)')
    return df

def normalize_weather_columns(df: pd.DataFrame) -> pd.DataFrame:
    df_weather = pd.json_normalize(df['weather'].apply(lambda x: x[0]))
    
    df_weather = df_weather.rename(columns={
        'id': 'weather_id',
        'main': 'weather_main',
        'description': 'weather_description',
        'icon': 'weather_icon'
    })
    
    df = pd.concat([df, df_weather], axis=1)
    logging.info(f"\n 'weather' column normalized - {len(df.columns)} columns")
    return df

def drop_columns(df: pd.DataFrame, columns_names: list[str]) -> pd.DataFrame:
    logging.info(f'\n removing columns: {columns_names}')
    existing = [c for c in columns_names if c in df.columns]
    df = df.drop(columns=existing)
    logging.info(f'columns removed - {len(df.columns)} columns remaining')
    return df 

def rename_columns(df: pd.DataFrame, columns_names: dict[str, str]) -> pd.DataFrame:
    logging.info(f'\n renaming {len(columns_names)} columns..')
    df = df.rename(columns=columns_names)
    logging.info('columns renamed')
    return df 
    
def normalize_datetime_columns(df: pd.DataFrame, columns_names: list[str]) -> pd.DataFrame:
    logging.info(f'\n converting columns to datetime: {columns_names}')
    for name in columns_names:
        if name in df.columns:
            df[name] = pd.to_datetime(df[name], unit='s', utc=True).dt.tz_convert('America/Sao_Paulo')
    logging.info('columns converted to datetime\n')    
    return df

def data_transformations(path_name: Path) -> pd.DataFrame:
    print('\n starting transformations')
    start = time.time()

    df = create_dataframe(path_name)
    df = normalize_weather_columns(df)
    df = drop_columns(df, columns_names_to_drop)
    df = rename_columns(df, columns_names_to_rename)
    df = normalize_datetime_columns(df, columns_to_normalize_datetime)

    elapsed = time.time() - start
    logging.info(f'transformations completed in {elapsed:.3f}s\n')
    return df