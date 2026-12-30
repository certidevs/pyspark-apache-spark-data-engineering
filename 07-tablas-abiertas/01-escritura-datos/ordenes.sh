#!/usr/bin/env bash
# Escritura de datos en PySpark: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 07-tablas-abiertas/01-escritura-datos
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Escribir las ventas en Parquet ===

# En Ubuntu y WSL 2: export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
export JAVA_HOME="$(/usr/libexec/java_home -v 21)"
uv sync
uv run comprobar.py

# === Sobrescribir un mes sin borrar los demás ===

uv run escribir_ventas.py
uv run correccion.py static
find salida/ventas -maxdepth 2 -type d | sort

uv run escribir_ventas.py
uv run correccion.py dynamic
find salida/ventas -type d | wc -l

# === Los modos cuando la carpeta ya existe ===

uv run escribir_ventas.py
uv run fallos.py
test -d salida/ventas.csv && echo "salida/ventas.csv es una carpeta"
