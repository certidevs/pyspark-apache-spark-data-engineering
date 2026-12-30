#!/usr/bin/env bash
# Clustering y PCA con MLlib en PySpark: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 09-ml/05-clustering-pca
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Tres variables por cliente: recencia, frecuencia e importe ===

uv run segmentar.py 2>/dev/null

# === Sin escalar, manda el importe ===

uv run sin_escalar.py 2>/dev/null

# === PCA: tres variables en una ===

uv run pca.py 2>/dev/null

# === La semilla renumera los grupos ===

uv run semilla.py 2>/dev/null
