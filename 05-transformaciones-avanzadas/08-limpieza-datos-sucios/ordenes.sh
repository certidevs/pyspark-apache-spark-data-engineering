#!/usr/bin/env bash
# Limpieza de un fichero con errores: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 05-transformaciones-avanzadas/08-limpieza-datos-sucios
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === El fallo: quitar repetidos solo por pedido ===

uv run python limpieza_duplicados.py

# === Arreglar lo conocido y apartar lo imposible con motivo ===

uv run python limpieza_completa.py
