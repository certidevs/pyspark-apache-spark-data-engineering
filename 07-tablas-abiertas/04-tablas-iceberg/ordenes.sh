#!/usr/bin/env bash
# Tablas Iceberg con PySpark: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 07-tablas-abiertas/04-tablas-iceberg
# Después, cópialas de una en una en esa misma terminal.

# === Por qué Iceberg va en su propio entorno ===

# En Ubuntu y WSL 2: export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
export JAVA_HOME="$(/usr/libexec/java_home -v 21)"
cd brujula-spark/iceberg
uv sync
uv run comprobar.py

# === MERGE, renombrar y volver atrás ===

uv run iceberg_pedidos.py
uv run iceberg_merge.py
