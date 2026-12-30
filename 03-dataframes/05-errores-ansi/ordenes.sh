#!/usr/bin/env bash
# Errores de datos y modo ANSI: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 03-dataframes/05-errores-ansi
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Leer el error antes de corregirlo ===

uv run errores.py 2>/dev/null

# === Convertir sin perder de vista los datos ===

uv run seguras.py 2>/dev/null

# === Índices que empiezan en cero o uno ===

uv run get.py 2>/dev/null

# === Un agregado puede ocultar una conversión fallida ===

uv run sin_ansi.py 2>/dev/null
