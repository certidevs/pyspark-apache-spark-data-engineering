#!/usr/bin/env bash
# Funciones de fecha y tiempo en PySpark: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 05-transformaciones-avanzadas/05-funciones-fecha
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Leer dos formatos de fecha sin perder filas ===

uv run python fechas_exportacion.py

# === El fallo con to_date y la trampa de YYYY ===

uv run python fechas_error_formato.py

# === El error de una hora y el cambio de día por zona horaria ===

uv run python fechas_zonas.py

# === Sumar meses, truncar semanas y contar días ===

uv run python fechas_calculos.py
