#!/usr/bin/env bash
# Esquemas y tipos de datos en PySpark: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 03-dataframes/02-esquemas-tipos-datos
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === El esquema de pedidos, de dos formas ===

uv run pedidos.py 2>/dev/null

# === La cadena corta dice lo mismo ===

uv run cadena.py 2>/dev/null

# === El dinero va en decimal ===

uv run ventas.py 2>/dev/null

uv run dinero.py 2>/dev/null

# === TIMESTAMP con zona y sin zona ===

uv run zonas.py 2>/dev/null

# === Un ejemplo anidado, y nada más ===

uv run anidados.py 2>/dev/null

# === El fallo: un número que no cabe ===

uv run desbordamiento.py 2>/dev/null
