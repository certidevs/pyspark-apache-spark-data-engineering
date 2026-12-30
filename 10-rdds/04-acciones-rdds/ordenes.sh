#!/usr/bin/env bash
# Acciones de RDDs: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 10-rdds/04-acciones-rdds
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Muestras seguras frente a collect() y countByKey() ===

uv run python acciones_driver.py

# === reduce(), fold() y la trampa del valor inicial ===

uv run python reduce_fold_stats.py

# === foreach() y saveAsTextFile() se quedan en el clúster ===

uv run python guardar_rdd.py
