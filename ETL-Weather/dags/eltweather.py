from airflow import DAG
from airflow.decorators import task
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime

LATITUDE = 51.5074
LONGITUDE = -0.1278
POSTGRES_CONN_ID = 'postgres_default'
API_CONN_ID = 'open_meteo_api'

default_args = {
    'owner': 'Difa',
    'start_date': datetime(2025, 9, 1),
}

with DAG(
    dag_id='weather_etl_pipeline',
    default_args=default_args,
    schedule='@daily',           
    catchup=False,
    tags=['weather'],
) as dag:

    @task()
    def extract_weather_data():
        http = HttpHook(http_conn_id=API_CONN_ID, method='GET')
        endpoint = f'/v1/forecast?latitude={LATITUDE}&longitude={LONGITUDE}&current_weather=true'
        resp = http.run(endpoint)
        resp.raise_for_status()
        return resp.json()

    @task()
    def transform_weather_data(payload: dict):
        data = payload.get('current_weather', {})
        return {
            'latitude': LATITUDE,
            'longitude': LONGITUDE,
            'temperature': data.get('temperature'),
            'windspeed': data.get('windspeed'),
            'winddirection': data.get('winddirection'),
            'weathercode': data.get('weathercode'),
        }

    @task()
    def load_weather_data(row: dict):
        pg = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        conn = pg.get_conn()
        cur = conn.cursor()

        cur.execute("""
            CREATE TABLE IF NOT EXISTS weather_data (
                latitude float,
                longitude float,
                temperature float,
                windspeed float,
                winddirection integer,
                weathercode integer,
                ts timestamp default current_timestamp
            );
        """)

        cur.execute(
            """
            INSERT INTO weather_data (
                latitude, longitude, temperature, windspeed, winddirection, weathercode
            ) VALUES (%s, %s, %s, %s, %s, %s)
            """,
            (
                row['latitude'],
                row['longitude'],
                row['temperature'],
                row['windspeed'],
                row['winddirection'],
                row['weathercode'],
            )
        )

        conn.commit()
        cur.close()

    # Task dependencies
    raw = extract_weather_data()
    transformed = transform_weather_data(raw)
    load_weather_data(transformed)
