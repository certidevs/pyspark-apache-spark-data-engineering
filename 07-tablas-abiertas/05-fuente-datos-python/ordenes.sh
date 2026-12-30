#!/usr/bin/env bash
# Una API como fuente de datos: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 07-tablas-abiertas/05-fuente-datos-python
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Preparar el almacén ===

# En Ubuntu y WSL 2: export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
export JAVA_HOME="$(/usr/libexec/java_home -v 21)"
uv sync
uv run comprobar.py

uv run almacen.py

# === El fallo: la página 3 contesta 503 ===

uv run almacen.py --averia
