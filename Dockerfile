FROM apache/airflow:2.9.3

USER root

# Instalar dependencias para descargar el binario
RUN apt-get update && apt-get install -y wget unzip

# Descargar e instalar DuckDB CLI
RUN wget https://github.com/duckdb/duckdb/releases/download/v1.0.0/duckdb_cli-linux-amd64.zip -O /tmp/duckdb.zip && \
    unzip /tmp/duckdb.zip -d /usr/local/bin && \
    chmod +x /usr/local/bin/duckdb

USER airflow

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt
