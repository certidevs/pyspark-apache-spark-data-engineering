#!/usr/bin/env bash
# Ordenación, conjuntos y operaciones de filas: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 03-dataframes/07-ordenacion-conjuntos
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Los diez pedidos mayores ===

uv run mayores.py 2>/dev/null

# === La ordenación global reparte los datos por rangos ===

uv run plan.py 2>/dev/null

# === Repetidas sin garantía ===

uv run duplicados.py 2>/dev/null

# === El fallo: union une por posición ===

uv run union.py 2>/dev/null

uv run exceptall.py 2>/dev/null
