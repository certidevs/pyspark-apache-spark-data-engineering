#!/usr/bin/env bash
# Persistencia y caché de RDDs: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 10-rdds/05-persistencia-rdds
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Qué hace RDD.cache() frente a DataFrame.cache() ===

uv run python niveles_y_error.py

# === Tres acciones con y sin caché ===

uv run python reuso_acumulador.py

# === Cuando no cabe en memoria: MEMORY_ONLY frente a MEMORY_AND_DISK ===

uv run python poca_memoria.py
