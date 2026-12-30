#!/usr/bin/env bash
# Agrupación y agregación de DataFrames: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 03-dataframes/06-agrupacion-agregacion
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Ventas, unidades y pedidos por canal ===

uv run canal.py 2>/dev/null

# === Subtotales y total con rollup ===

uv run rollup.py 2>/dev/null

# === stddev sí se calcula por partes ===

uv run plan.py 2>/dev/null

# === El fallo: count(columna) no es count(*) ===

uv run conteo.py 2>/dev/null

# === Exacto o aproximado ===

uv run aprox.py 2>/dev/null
