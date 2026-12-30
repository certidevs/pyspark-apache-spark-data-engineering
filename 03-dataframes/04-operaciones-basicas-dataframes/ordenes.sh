#!/usr/bin/env bash
# Operaciones básicas con DataFrames: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 03-dataframes/04-operaciones-basicas-dataframes
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Elegir columnas y filas ===

uv run lineas.py 2>/dev/null

# === El importe de cada línea ===

uv run importe.py 2>/dev/null

# === ¿Cuadra con ventas.csv? ===

uv run comparar.py 2>/dev/null

# === Varias columnas de golpe ===

uv run varias.py 2>/dev/null

# === El fallo: and y los paréntesis ===

uv run fallo.py 2>/dev/null
