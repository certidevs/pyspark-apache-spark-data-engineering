#!/usr/bin/env bash
# JSON cambiante con VARIANT: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 05-transformaciones-avanzadas/04-json-variant
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Qué se pierde al deducir el esquema ===

uv run python variant_inferido.py

# === Leer con singleVariantColumn y descubrir formas ===

uv run python variant_leer.py

# === El fallo: convertir un objeto a número detiene el programa ===

uv run python variant_error.py

# === Leer sin caer, abrir las compras y guardar en Parquet ===

uv run python variant_seguro.py
