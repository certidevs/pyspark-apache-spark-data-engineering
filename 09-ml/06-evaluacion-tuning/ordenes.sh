#!/usr/bin/env bash
# Evaluación y ajuste de modelos: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 09-ml/06-evaluacion-tuning
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Separar selección y evaluación final ===

uv run clientes.py 2>/dev/null

# === Contar la rejilla antes de lanzarla ===

uv run rejilla.py 2>/dev/null

# === Comparar familias junto a la variación entre pliegues ===

uv run pliegues.py 2>/dev/null

# === Reducir coste con una única validación ===

uv run tvs.py 2>/dev/null

# === La prueba se usa una sola vez ===

uv run otra_division.py 2>/dev/null

uv run final.py 2>/dev/null
