"""
DAG: fakecommerce_etl
Description:
        - It extracts info from DummyJSON API
        - Processes and loads data in PostgreSQL inside 'raw' schema (bronze layer)
        - Processes and loads data in PostgreSQL inside 'staging' schema (silver layer)
        - 1 per day execution
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.sensors.python import PythonSensor
from datetime import datetime
import os
import requests
import pandas as pd
import psycopg2 # DuckDB was replaced by PostgreSQL because of locks problems.
from psycopg2.extras import execute_values # Improve pipeline and enable integration with dbt and Power BI.


#----------------------------------------------
# GENERAL CONFIGURATION
#----------------------------------------------

# La conexion sale de variables de entorno, nunca hardcodeada.
# Ver .env.example para los valores esperados.
#
# Nota historica: este pipeline empezo sobre DuckDB
#   DB_PATH = "/opt/airflow/warehouse/warehouse.duckdb"
# y se migro a PostgreSQL por problemas de locks en escrituras concurrentes.
# La migracion ademas habilito la integracion con dbt y Power BI.

PG_CONN = {
    "host": os.environ.get("POSTGRES_HOST", "host.docker.internal"),
    "dbname": os.environ.get("POSTGRES_DB", "airflow"),
    "user": os.environ.get("POSTGRES_USER", "postgres"),
    "password": os.environ["POSTGRES_PASSWORD"],
    "port": int(os.environ.get("POSTGRES_PORT", 5432)),
}


def get_postgres_connection():
    """Devuelve conexión a PostgreSQL usando psycopg2"""
    return psycopg2.connect(**PG_CONN)


#----------------------------------------------
# SENSORS
#----------------------------------------------

def api_is_available():  # Here is for check if api is working well and without complications
    try:
        r = requests.get("https://dummyjson.com/products", timeout=5)
        return r.status_code == 200
    except:
        return False


def table_exists(table_name):  # Here is for check if tables exists in PostgreSQL Raw schema
    conn = get_postgres_connection()
    cur = conn.cursor()

    cur.execute(
        """
        SELECT COUNT(*)
        FROM information_schema.tables
        WHERE table_schema='raw'
        AND table_name=%s;
        """,
        (table_name,)
    )

    result = cur.fetchone()[0]

    cur.close()
    conn.close()

    return result == 1


#----------------------------------------------
# EXTRACT + LOAD FUNCTIONS
#----------------------------------------------

def fetch_all_from_dummyjson(endpoint, key):
    base_url = f"https://dummyjson.com/{endpoint}"  # for each source

    # first request → gives us total records
    first = requests.get(f"{base_url}?limit=1&skip=0").json()
    total = first["total"]  # extract every row

    limit = 100  # dummyjson let us to extract until 100 per request
    all_items = []

    for skip in range(0, total, limit):
        url = f"{base_url}?limit={limit}&skip={skip}"
        page = requests.get(url).json()
        all_items.extend(page[key])

    return all_items


def load_api_to_postgres(endpoint, table_name):
    """
    Extracts data from DummyJSON endpoint and load into RAW tables in PostgreSQL
    endpoint -> from API (products, users, carts)
    table_name -> table name in RAW schema
    """

    # Correct key according to API
    if endpoint == "products":
        key = "products"
    elif endpoint == "users":
        key = "users"
    elif endpoint == "carts":
        key = "carts"

    # all records with pagination
    records = fetch_all_from_dummyjson(endpoint, key)

    # to DataFrame
    df = pd.DataFrame(records)

    # Load into PostgreSQL
    conn = get_postgres_connection()
    cur = conn.cursor()

    # Ensure schema raw exists
    # cur.execute("CREATE SCHEMA IF NOT EXISTS raw;")

    # For only one snapshot per dataset
    # Create table if not exists
    column_definitions = ", ".join([f"{col} TEXT" for col in df.columns])

    cur.execute(
        f"""
        CREATE TABLE IF NOT EXISTS raw.{table_name} (
            {column_definitions}
        );
        """
    )

    # Empty the table but keep structure
    cur.execute(f"TRUNCATE TABLE raw.{table_name};")


    # Insert data using psycopg2 execute_values (fastest method)
    rows = df.astype(str).values.tolist()

    execute_values(
        cur,
        f"INSERT INTO raw.{table_name} ({', '.join(df.columns)}) VALUES %s",
        rows
    )

    conn.commit()
    cur.close()
    conn.close()


# These 3 functions are the ones used in the DAG
def load_products():
    load_api_to_postgres("products", "products")


def load_customers():
    load_api_to_postgres("users", "customers")  # users data in API will be customers data in datalake


def load_orders():
    load_api_to_postgres("carts", "carts")  # carts data in API will be orders data in datalake

#----------------------------------------------
# DAG DEFINITION
#----------------------------------------------

with DAG(
    dag_id="fakecommerce_etl",
    start_date=datetime(2025, 1, 1),
    schedule_interval="0 12 * * 0",  # Sundays midday
    catchup=False,  # with False it executes from todays datetime, not from the 'start_date'
    tags=["ecommerce", "dummyjson", "etl", "postgres"]  # only tags for Airflow UI
) as dag:

    # Sensor 1: check if API is working
    wait_for_api = PythonSensor(
        task_id="wait_for_api",
        python_callable=api_is_available,
        poke_interval=10,  # check every 10 secs
        timeout=120  # max time checking 120 secs
    )

    # task 1: load products table
    t1_load_products = PythonOperator(
        task_id='load_products',
        python_callable=load_products  # from functions
    )

    # Sensor 2: check if raw.products table exists
    wait_for_products_table = PythonSensor(
        task_id="wait_for_products_table",
        python_callable=lambda: table_exists("products"),
        poke_interval=10,
        timeout=120  # max time checking
    )

    # task 2: load customers table
    t2_load_customers = PythonOperator(
        task_id='load_customers',
        python_callable=load_customers  # from functions
    )

    #task 3: load carts table
    t3_load_orders = PythonOperator(
        task_id='load_orders',
        python_callable=load_orders  # from functions
    )


    # dbt run
    dbt_run = BashOperator(
    task_id="dbt_run",
    bash_command=(
        "cd /opt/airflow/dbt && "
        "dbt run --profiles-dir /opt/airflow/dbt/.dbt"
    ))

    # dbt test
    dbt_test = BashOperator(
    task_id="dbt_test",
    bash_command=(
        "cd /opt/airflow/dbt && "
        "dbt test --profiles-dir /opt/airflow/dbt/.dbt"
    ))

    # Execution order
    wait_for_api >> t1_load_products >> wait_for_products_table >> t2_load_customers >> t3_load_orders >> dbt_run >> dbt_test
