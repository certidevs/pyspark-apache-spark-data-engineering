#!/usr/bin/env bash
# Cargas repetibles con MERGE: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 07-tablas-abiertas/03-cargas-incrementales-merge
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Preparar la sesión de Delta ===

# En Ubuntu y WSL 2: export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
export JAVA_HOME="$(/usr/libexec/java_home -v 21)"
uv sync
uv run comprobar.py
