"""
DAG: bank_csv_to_postgres

Lee el archivo bank.csv (separado por ';') y lo carga en la base de datos
PostgreSQL llamada 'bank', en la tabla 'bank'.

Requisitos previos (ya configurados en este entorno):
  - Base de datos 'bank' creada en el servidor PostgreSQL.
  - Conexión de Airflow 'postgres_bank' apuntando a esa base.
  - El archivo bank.csv disponible en dags/data/bank.csv (carpeta montada).
"""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

import pandas as pd
from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

# Ruta al CSV, relativa a este archivo de DAG (carpeta montada en el contenedor).
CSV_PATH = Path(__file__).parent / "data" / "bank.csv"

POSTGRES_CONN_ID = "postgres_bank"
TABLE_NAME = "bank"


@dag(
    dag_id="bank_csv_to_postgres",
    description="Carga bank.csv en la base de datos PostgreSQL 'bank'.",
    schedule=None,            # Se ejecuta manualmente (trigger).
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["bank", "csv", "postgres", "curso-datos"],
)
def bank_csv_to_postgres():

    @task
    def load_csv_to_postgres() -> int:
        """Lee el CSV y lo escribe en PostgreSQL. Devuelve el número de filas."""
        # El CSV usa ';' como separador y comillas dobles en los textos.
        df = pd.read_csv(CSV_PATH, sep=";")

        # Engine SQLAlchemy obtenido desde la conexión de Airflow.
        engine = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID).get_sqlalchemy_engine()

        df.to_sql(
            TABLE_NAME,
            engine,
            if_exists="replace",   # Reemplaza la tabla en cada ejecución.
            index=False,
            chunksize=1000,
            method="multi",
        )

        print(f"Cargadas {len(df)} filas en la tabla '{TABLE_NAME}'.")
        return len(df)

    load_csv_to_postgres()


bank_csv_to_postgres()
