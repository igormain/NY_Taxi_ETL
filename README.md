# NY Taxi ETL Pipeline

ETL pipeline for NYC Yellow Taxi trip data using Python, pandas, and PostgreSQL.

## Stack
- Python (pandas, SQLAlchemy)
- PostgreSQL (Docker)
- SQL

## Pipeline
1. **Extract** — load raw parquet data, explore missing values and duplicates
2. **Transform** — clean data, remove anomalies, add new features
3. **Load** — upload cleaned data to PostgreSQL via SQLAlchemy

## Data
NYC Yellow Taxi Trip Records (January 2026)  
Source: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

Download the parquet file and place it in the project root before running.

## How to run
1. Start PostgreSQL container:
docker run --name taxi_db -e POSTGRES_USER=admin -e POSTGRES_PASSWORD=admin -e POSTGRES_DB=taxi_db -p 5432:5432 -d postgres:15
2. Run scripts in order:
python extract_explore.py
python transform.py
python load_to_db.py
3. Run SQL queries from `analysis.sql` in DBeaver or psql.

## SQL Analysis
- Top 5 hours by average fare
- Trip count by day of week
- Average trip duration by passenger count
- Share of trips where tips exceed 30% of fare
- Trips with fare above average for their hour (correlated subquery)
