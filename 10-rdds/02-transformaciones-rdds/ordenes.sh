#!/usr/bin/env bash
# Transformaciones básicas de RDDs: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 10-rdds/02-transformaciones-rdds
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === map, filter, flatMap y distinct frente a DataFrames ===

uv run python equivalencias_rdd_df.py

# === El fallo de partir líneas CSV a mano ===

uv run python coma_comillas.py

# === mapPartitions y su equivalente mapInPandas ===

uv run python particiones_recurso.py

# === Por qué una lambda no cambia una variable de fuera ===

uv run python closure_trampa.py
