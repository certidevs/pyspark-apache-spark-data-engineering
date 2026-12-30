#!/usr/bin/env bash
# Regresión con MLlib en PySpark: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 09-ml/04-regresion
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Dos modelos y dos referencias, en euros ===

uv run comparar.py 2>/dev/null

# === Leer el modelo lineal: coeficientes y pValues ===

uv run coeficientes.py 2>/dev/null

# === Dónde se equivoca: residuos por tramo ===

uv run residuos.py 2>/dev/null

# === Predicciones negativas: el modelo no sabe que el gasto no es negativo ===

uv run extremos.py 2>/dev/null
