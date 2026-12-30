#!/usr/bin/env bash
# Lectura de datos en PySpark: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 03-dataframes/03-lectura-datos
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Declarar el esquema evita inferir tipos ===

uv run inferir.py 2>/dev/null

# === Elegir qué hacer con una fila rota ===

uv run modos.py 2>/dev/null

# === Parquet guarda los tipos y sus estadísticas ===

uv run parquet.py 2>/dev/null

# === Leer JSON, ORC y XML ===

uv run formatos.py 2>/dev/null

# === Repartir archivos comprimidos ===

uv run comprimir.py 2>/dev/null
