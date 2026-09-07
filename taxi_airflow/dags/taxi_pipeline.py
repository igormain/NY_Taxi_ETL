from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import pandas as pd
from sqlalchemy import create_engine, text
from io import StringIO
import csv

def extract():
    parquet = pd.read_parquet(
        '/opt/airflow/data/yellow_tripdata_2026-01.parquet',
        columns=[
            'VendorID', 'tpep_pickup_datetime', 'tpep_dropoff_datetime',
            'passenger_count', 'trip_distance', 'RatecodeID',
            'store_and_fwd_flag', 'PULocationID', 'DOLocationID',
            'payment_type', 'fare_amount', 'extra', 'mta_tax',
            'tip_amount', 'tolls_amount', 'improvement_surcharge',
            'total_amount', 'congestion_surcharge', 'Airport_fee'
        ]
    )
    parquet = parquet.drop_duplicates()
    parquet.to_csv('/opt/airflow/data/raw.csv', index=False)
    print(f'Extracted {len(parquet)} rows')

def transform():
    parquet = pd.read_csv('/opt/airflow/data/raw.csv')
    parquet = parquet[(parquet['fare_amount'] > 0) & (parquet['trip_distance'] > 0)]
    parquet['tpep_pickup_datetime'] = pd.to_datetime(parquet['tpep_pickup_datetime'])
    parquet['tpep_dropoff_datetime'] = pd.to_datetime(parquet['tpep_dropoff_datetime'])
    trip_duration = parquet['tpep_dropoff_datetime'] - parquet['tpep_pickup_datetime']
    parquet = parquet[(trip_duration > pd.Timedelta(0)) & (trip_duration < pd.Timedelta(hours=3))]
    trip_duration = parquet['tpep_dropoff_datetime'] - parquet['tpep_pickup_datetime']
    parquet['trip_duration_min'] = trip_duration.dt.total_seconds() / 60
    parquet['hour_of_day'] = parquet['tpep_pickup_datetime'].dt.hour
    parquet['day_of_week'] = parquet['tpep_pickup_datetime'].dt.day_name()
    parquet['avg_speed_kmh'] = (parquet['trip_distance'] * 1.609344) / parquet['trip_duration_min'] * 60
    parquet.to_csv('/opt/airflow/data/clean.csv', index=False)

def psql_insert_copy(table, conn, keys, data_iter):
    dbapi_conn = conn.connection
    with dbapi_conn.cursor() as cur:
        s_buf = StringIO()
        writer = csv.writer(s_buf)
        writer.writerows(data_iter)
        s_buf.seek(0)

        sql = 'COPY {} ({}) FROM STDIN WITH CSV'.format(
            table.name, ', '.join(f'"{key}"' for key in keys))
        cur.copy_expert(sql=sql, file=s_buf)

def load():
    df = pd.read_csv('/opt/airflow/data/clean.csv')
    engine = create_engine('postgresql://admin:admin@host.docker.internal:5432/taxi_db')
    df.to_sql('staging_trips', engine, if_exists='replace', index=False, chunksize=10000, method =psql_insert_copy)
    with engine.connect() as connection:
        result = connection.execute(text(
            'INSERT INTO trips_partitioned ("VendorID", tpep_pickup_datetime, tpep_dropoff_datetime, passenger_count, trip_distance, "RatecodeID", store_and_fwd_flag, pulocationid, dolocationid, payment_type, fare_amount, extra, mta_tax, tip_amount, tolls_amount, improvement_surcharge, total_amount, congestion_surcharge, "Airport_fee", trip_duration_min, hour_of_day, day_of_week, avg_speed_kmh) '
            'SELECT "VendorID", tpep_pickup_datetime::timestamp, tpep_dropoff_datetime::timestamp, passenger_count, trip_distance, "RatecodeID", store_and_fwd_flag, "PULocationID", "DOLocationID", payment_type, fare_amount, extra, mta_tax, tip_amount, tolls_amount, improvement_surcharge, total_amount, congestion_surcharge, "Airport_fee", trip_duration_min, hour_of_day, day_of_week, avg_speed_kmh FROM staging_trips '
            'ON CONFLICT (tpep_pickup_datetime, tpep_dropoff_datetime, trip_distance, pulocationid, dolocationid) DO NOTHING'
        ))

with DAG(
    dag_id='taxi_pipeline',
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
) as dag:

    t1 = PythonOperator(task_id='extract', python_callable=extract)
    t2 = PythonOperator(task_id='transform', python_callable=transform)
    t3 = PythonOperator(task_id='load', python_callable=load)

    t1 >> t2 >> t3