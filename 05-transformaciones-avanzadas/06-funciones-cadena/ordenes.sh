#!/usr/bin/env bash
# Funciones de cadena de texto en PySpark: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 05-transformaciones-avanzadas/06-funciones-cadena
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Unificar ciudades e importes en formato español ===

uv run python cadenas_limpieza.py

# === Tres errores frecuentes: replace, substr y concat ===

uv run python cadenas_concat.py

# === Extraer patrones y el engaño de regexp_extract ===

uv run python cadenas_regex.py
