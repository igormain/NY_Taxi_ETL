# NY_Taxi_ETL

End-to-end ETL pipeline for NYC Yellow Taxi trip data: extract → transform → load, оркестрируется через Airflow, данные льются в партиционированную таблицу PostgreSQL.

## Стек

- **Orchestration:** Apache Airflow (Docker)
- **Storage:** PostgreSQL (партиционированная таблица `trips_partitioned`)
- **Processing:** Python, pandas
- **Analytics benchmark:** ClickHouse (см. [`BENCHMARK.md`](./BENCHMARK.md))

## Архитектура пайплайна

DAG `taxi_pipeline.py` выполняет три шага:

1. **Extract** (`extract_explore.py`) — загрузка сырых данных NYC Taxi (Parquet)
2. **Transform** (`transform.py`) — очистка и подготовка данных
3. **Load** (`load_to_db.py`) — инкрементальная загрузка в PostgreSQL

Данные пишутся через staging-таблицу с `INSERT ... SELECT ... ON CONFLICT DO NOTHING` — уникальность поездки проверяется по составному constraint `unique_trip` (`tpep_pickup_datetime, tpep_dropoff_datetime, trip_distance, pulocationid, dolocationid`), что защищает от дублей при повторных запусках DAG.

## Оптимизации

- **Bulk load через COPY:** кастомный `method=psql_insert_copy` для `to_sql()` (COPY FROM STDIN вместо построчных INSERT) — сократил время `load()` с ~24 до ~11 минут на 3.5 млн строк.
- **Индексы:** на `trips_partitioned` — `idx_partitioned_pickup` (на `tpep_pickup_datetime`, для точечного поиска и pruning) и `unique_trip` (составной, используется conflict arbiter'ом при вставке). Через `EXPLAIN (ANALYZE, BUFFERS)` подтверждено, что узкое место `INSERT ... ON CONFLICT` — CPU на сравнения при conflict-check, а не диск (buffers hit >> read).
- **Партиционирование:** таблица разбита по неделям/месяцам — даёт partition pruning на запросах с диапазоном по дате.

## Структура проекта

```
NY_Taxi_ETL/
├── taxi_airflow/          # Airflow DAG и конфигурация
├── extract_explore.py     # Extract-шаг
├── transform.py           # Transform-шаг
├── load_to_db.py          # Load-шаг (incremental, COPY-based)
├── analysis.sql           # Аналитические SQL-запросы
├── BENCHMARK.md           # Postgres vs ClickHouse — сравнение
└── README.md
```

## Как запустить

```bash
cd taxi_airflow
docker compose up -d
```

DAG `taxi_pipeline.py` доступен в Airflow UI на `localhost:8080`.

## Аналитика

PostgreSQL vs ClickHouse на одинаковом датасете (3.5 млн строк) — сравнение производительности на агрегациях и точечных запросах, с объяснением архитектурных причин разницы: см. [`BENCHMARK.md`](./BENCHMARK.md).
