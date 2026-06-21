import requests 
import json
import time
import psutil
import os
from pathlib import Path
from datetime import datetime

import logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

def extract_weather_data(url: str, city_slug: str, data_dir: str = '/opt/airflow/data') -> dict:
    process = psutil.Process(os.getpid())
    mem_before = process.memory_info().rss / 1024 / 1024
    start_time = time.time()

    try:
        response = requests.get(url, timeout=10)
        latency_api = time.time() - start_time

        if response.status_code != 200:
            logging.error(f'[{city_slug}] Request failed: {response.status_code}')
            return {}

        data = response.json()

        if not data:
            logging.warning(f'[{city_slug}] No data returned')
            return {}

        output_path = Path(data_dir) / f'weather_{city_slug}.json'
        output_path.parent.mkdir(parents=True, exist_ok=True)

        with open(output_path, 'w') as f:
            json.dump(data, f, indent=4)

        elapsed = time.time() - start_time
        mem_after = process.memory_info().rss / 1024 / 1024

        logging.info(f'[{city_slug}] File saved to {output_path} | time: {elapsed:.2f}s | mem: {mem_after:.1f}MB')

        return {
            'city_slug': city_slug,
            'status_code': response.status_code,
            'latency_api_s': round(latency_api, 4),
            'extract_elapsed_s': round(elapsed, 4),
            'mem_before_mb': round(mem_before, 2),
            'mem_after_mb': round(mem_after, 2),
            'payload_bytes': len(response.content),
            'collected_at': datetime.now().isoformat(),
        }

    except requests.exceptions.Timeout:
        logging.error(f'[{city_slug}] Request timed out')
        return {}
    except Exception as e:
        logging.error(f'[{city_slug}] Unexpected error: {e}')
        return {}