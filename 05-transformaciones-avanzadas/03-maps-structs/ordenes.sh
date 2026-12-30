#!/usr/bin/env bash
# Maps y Structs en PySpark: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 05-transformaciones-avanzadas/03-maps-structs
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Guardar y cambiar campos fijos con struct ===

uv run python structs_campos.py

# === Atributos variables con map y claves que faltan ===

uv run python mapas_atributos.py

# === De struct a JSON y el fallo del esquema mal escrito ===

uv run python struct_json.py
