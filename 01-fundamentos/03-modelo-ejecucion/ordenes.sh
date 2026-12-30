#!/usr/bin/env bash
# Modelo de ejecución de Spark: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 01-fundamentos/03-modelo-ejecucion
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Comprobar que nada se ejecuta ===

uv run modelo_ejecucion.py

# === Por qué espera Spark ===

uv run plan.py

# === El error sale cuando pides el resultado ===

uv run division_cero.py
