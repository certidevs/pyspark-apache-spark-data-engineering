#!/usr/bin/env bash
# Pandas API on Spark: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 03-dataframes/08-pandas-api
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === El mismo cálculo, dos sintaxis ===

uv run con_pandas.py 2>/dev/null
uv run con_ps.py 2>/dev/null

# === El fallo: drop no acepta inplace ===

uv run fallo.py 2>/dev/null

# === Sumar dos DataFrames distintos es un join ===

uv run suma.py 2>/dev/null

# === Dividir por cero da inf, no un error ===

uv run division.py 2>/dev/null

# === El gráfico usa plotly ===

uv run grafico.py 2>/dev/null
