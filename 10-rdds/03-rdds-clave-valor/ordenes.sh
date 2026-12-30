#!/usr/bin/env bash
# RDDs de clave-valor: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 10-rdds/03-rdds-clave-valor
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === reduceByKey frente a groupByKey y groupBy().agg() ===

uv run python shuffle_canales.py

# === El fallo de promediar medias con reduceByKey ===

uv run python medias_canal.py

# === Cruzar pares: join, leftOuterJoin, cogroup y el reparto con mapValues ===

uv run python joins_y_reparto.py
