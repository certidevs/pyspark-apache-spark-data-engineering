#!/usr/bin/env bash
# Arquitectura de Apache Spark: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 01-fundamentos/02-arquitectura-spark
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Ocho tareas y distintos hilos ===

uv run arquitectura_local.py 2
uv run arquitectura_local.py 4

# === No traigas todo al driver ===

uv run limite_driver.py
