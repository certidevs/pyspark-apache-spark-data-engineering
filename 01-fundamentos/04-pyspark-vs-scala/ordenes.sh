#!/usr/bin/env bash
# PySpark vs Spark Scala: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 01-fundamentos/04-pyspark-vs-scala
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Quién calcula cuando escribes en Python ===

uv run puente.py

# === Tres formas de convertir kilos a libras ===

uv run velocidad.py

# === La misma consulta en Scala ===

uv run spark-shell --master "local[4]" --conf spark.ui.enabled=false -i velocidad.scala
