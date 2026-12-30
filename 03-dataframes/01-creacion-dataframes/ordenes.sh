#!/usr/bin/env bash
# Creación de DataFrames: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 03-dataframes/01-creacion-dataframes
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Para empezar ===

uv sync

# === Sin esquema, Spark adivina ===

uv run sin_esquema.py 2>/dev/null

# === Con el esquema, decides tú ===

uv run con_esquema.py 2>/dev/null

# === Desde pandas y de vuelta ===

uv run desde_pandas.py 2>/dev/null

# === Cuando una fila no encaja ===

uv run fallo.py 2>/dev/null
