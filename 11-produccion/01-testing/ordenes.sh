#!/usr/bin/env bash
# Testing de aplicaciones PySpark: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 11-produccion/01-testing
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Para empezar ===

uv sync

# === Una sesión compartida ===

uv run pytest -v --no-header

# === La comparación también puede mentir ===

uv run python demostracion.py

# === El esquema necesita otra mirada ===

uv run python esquema.py

# === El fichero real deja ver el cuadre ===

uv run python ejecutar_limpieza.py
