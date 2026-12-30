#!/usr/bin/env bash
# Nulos y condicionales en PySpark: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 05-transformaciones-avanzadas/07-nulos-condicionales
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Contar nulos y la lógica de tres valores ===

uv run python nulos_explorar.py

# === Cruzar nulos con eqNullSafe ===

uv run python nulos_join.py

# === Medias, fillna en silencio, when y nullif ===

uv run python nulos_condicionales.py
