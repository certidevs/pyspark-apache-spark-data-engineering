#!/usr/bin/env bash
# Introducción a Apache Spark: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 01-fundamentos/01-introduccion
# Después, cópialas de una en una en esa misma terminal.

# === Preparar el proyecto ===

cd brujula-spark
# En Ubuntu y WSL 2: export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
export JAVA_HOME="$(/usr/libexec/java_home -v 21)"

uv sync
uv run comprobar.py

# === Spark frente a pandas ===

time uv run ventas_pandas.py
time uv run ventas_canal.py

# === Cuando una columna no existe ===

uv run ventas_columna_incorrecta.py
