#!/usr/bin/env bash
# PySpark en Jupyter, Databricks y Google Colab: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 02-instalacion-entorno/04-jupyter-databricks
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Detecta un kernel distinto ===

/usr/bin/python3 -c "import pyspark"

# === Inicia Jupyter con Docker ===

docker run --rm -p 8888:8888 -v "$(pwd):/home/jovyan/work" quay.io/jupyter/pyspark-notebook:spark-4.3.0

docker run --rm --entrypoint spark-submit quay.io/jupyter/pyspark-notebook:spark-4.3.0 --version
