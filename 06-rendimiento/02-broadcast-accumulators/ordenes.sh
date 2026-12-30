#!/usr/bin/env bash
# Variables broadcast y accumulators: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 06-rendimiento/02-broadcast-accumulators
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === El catálogo viaja y la tabla grande se queda ===

uv run broadcast_join.py

# === Cuándo lo hace Spark por su cuenta ===

uv run broadcast_umbral.py

# === Cuando la tabla no cabe ===

uv run broadcast_no_cabe.py

# === Reglas difundidas para una UDF ===

uv run broadcast_udf.py

# === El accumulator que cuenta dos veces ===

uv run acumuladores.py
