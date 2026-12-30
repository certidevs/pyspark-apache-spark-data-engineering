#!/usr/bin/env bash
# Feature Engineering con MLlib: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 09-ml/02-feature-engineering
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === De pedidos a variables de cliente ===

uv run variables.py 2>/dev/null

# === La columna que se cuela del futuro ===

uv run fuga.py 2>/dev/null

# === La ciudad: diez posiciones o un número ===

uv run ciudad.py 2>/dev/null

# === Elegir variables sin mirar la etiqueta de la prueba ===

uv run seleccionar.py 2>/dev/null

# === Texto: TF-IDF sobre los nombres de producto ===

uv run texto.py 2>/dev/null
