#!/usr/bin/env bash
# Clasificación con MLlib en PySpark: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 09-ml/03-clasificacion
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Cinco modelos, los mismos datos ===

uv run comparar.py 2>/dev/null

# === La matriz de confusión dice en clientes lo que el porcentaje oculta ===

uv run matriz.py 2>/dev/null

# === Ponderar la clase que te importa ===

uv run peso_umbral.py 2>/dev/null
