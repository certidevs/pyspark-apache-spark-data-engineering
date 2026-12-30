#!/usr/bin/env bash
# Pipelines de MLlib en PySpark: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 09-ml/01-pipelines-ml
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Un cliente por fila, con una fecha de corte ===

uv run preparar.py 2>/dev/null

# === El Pipeline: índice, vector, escala y modelo ===

uv run pipeline.py 2>/dev/null

# === Guardar el modelo y predecir en otro programa ===

uv run guardar.py 2>/dev/null
uv run predecir.py 2>/dev/null

# === Una categoría nueva no detiene el programa ===

uv run keep.py 2>/dev/null
