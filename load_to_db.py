from sqlalchemy import create_engine
import pandas as pd

df = pd.read_csv('CleanDF.csv', low_memory=False)
#Создаём движок для подключения к БД
engine = create_engine('postgresql://admin:admin@localhost:5432/taxi_db')

df.to_sql('trips', engine, if_exists='replace', index = False, chunksize=10000)
