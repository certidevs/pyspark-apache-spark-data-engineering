#!/usr/bin/env bash
# Datos sesgados: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 06-rendimiento/03-sesgo-datos
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Una partición se lleva casi todo ===

uv run sesgo.py

# === Cuándo AQE lo parte solo ===

uv run sesgo_aqe.py

# === Salting: repartir la clave caliente ===

uv run sesgo_salting.py

# === Cuál conviene ===

uv run sesgo_variantes.py

# === Las claves nulas ===

uv run sesgo_nulos.py
