#!/usr/bin/env bash
# Arrays y explode en PySpark: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 05-transformaciones-avanzadas/02-arrays-explode
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Agrupar líneas en una lista y abrirlas con explode ===

uv run python pedidos_lista.py

# === Transformar y resumir sin abrir la lista ===

uv run python arrays_funciones.py

# === El fallo de los totales: abrir dos listas a la vez ===

uv run python arrays_zip_doble.py

# === Pedir una posición que no existe ===

uv run python arrays_indice_error.py
