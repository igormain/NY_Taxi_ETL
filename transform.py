from extract_explore import parquet
import pandas as pd

#фильтр fare_amount > 0 & trip_distance > 0 (1 пункт)
parquet = parquet[(parquet['fare_amount'] > 0) & (parquet['trip_distance'] > 0)]

duration = pd.Timedelta(hours = 3)
#Убираем поездки длиннее 3 часов (2 пункт):
# Через sub и инвертирование index
#time_travel = (parquet['tpep_dropoff_datetime'].sub(parquet['tpep_pickup_datetime'])) < duration
#parquet = parquet.drop(labels=parquet[~trip_duration].index)

#Через маску
trip_duration = parquet['tpep_dropoff_datetime'] - parquet['tpep_pickup_datetime']
parquet = parquet[(trip_duration > pd.Timedelta(0)) & (trip_duration < duration)]

#Создаём новую колонку trip_duration_min - длительность поездки в минутах (3 пункт)
trip_duration_min = trip_duration.dt.total_seconds() / 60
parquet['trip_duration_min'] = trip_duration_min

#Создаём новую колонку hour_of_day - час начала поездки (4 пункт)
hour_of_day = parquet['tpep_pickup_datetime'].dt.hour
parquet['hour_of_day'] = hour_of_day

#Создаём новую колонку day_of_week - день недели (5 пункт)
day_of_week = parquet['tpep_pickup_datetime'].dt.day_name()
parquet['day_of_week'] = day_of_week

avg_speed_kmh = (parquet['trip_distance'] * 1.609344) / parquet['trip_duration_min'] * 60
parquet['avg_speed_kmh'] = avg_speed_kmh

parquet.to_csv('CleanDF.csv', encoding = 'utf-8', index = False)

