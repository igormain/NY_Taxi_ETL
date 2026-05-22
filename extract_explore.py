import pandas as pd

parquet = pd.read_parquet('yellow_tripdata_2026-01.parquet')
#print(parquet.shape)
#print(parquet.dtypes)
#Отобразим первые 10 строк
#print(parquet.head(10))

#Находим колонки с пропусками — выведим их список и процент пропусков
missing = parquet.columns[parquet.isna().any()]
missing_df = pd.DataFrame({
    'Column':missing,
    'Percent': [parquet[col].isna().mean() * 100 for col in missing]
})
#print(missing_df)

#Удаляем дубликаты строк
parquet = parquet.drop_duplicates()
#print(parquet)




