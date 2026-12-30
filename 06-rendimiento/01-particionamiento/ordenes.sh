#!/usr/bin/env bash
# Particionamiento en PySpark: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 06-rendimiento/01-particionamiento
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Cuántas particiones hay y qué traen ===

uv run particiones.py

# === Medir el número de particiones de shuffle ===

uv run shuffle_particiones.py

# === repartition mueve datos y coalesce no ===

uv run repartition_coalesce.py

# === Guardar por anio y mes para leer un solo mes ===

uv run partitionby.py

# === Saltar carpetas no es filtrar dentro del fichero ===

uv run pushdown.py

# === Cuando el identificador lleva tilde ===

uv run anio_tilde.py
