#!/usr/bin/env bash
# Pivot y Unpivot en PySpark: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 05-transformaciones-avanzadas/01-pivot-unpivot
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Pasar meses a columnas con pivot ===

uv run python pivot_meses.py

# === El fallo: un mes fuera de la lista desaparece ===

uv run python pivot_falta_mes.py

# === Nulos en los cruces vacíos ===

uv run python pivot_nulos.py

# === Volver a formato largo con unpivot ===

uv run python unpivot_meses.py
