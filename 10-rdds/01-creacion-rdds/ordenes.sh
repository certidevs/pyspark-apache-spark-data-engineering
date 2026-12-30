#!/usr/bin/env bash
# Creación de RDDs: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 10-rdds/01-creacion-rdds
# Después, cópialas de una en una en esa misma terminal.

# === Para empezar ===

cd brujula-spark
uv sync

# === El programa antiguo frente a DataFrames ===

uv run python comparar_canal.py

# === Planes y serialización hacia Python ===

uv run python planes_canal.py

# === Crear RDDs: parallelize, textFile, binaryFiles y df.rdd ===

uv run python crear_rdds.py

# === En Spark Connect no existe df.rdd ===

uv run --with grpcio --with grpcio-status \
  --with googleapis-common-protos --with zstandard python connect_rdd.py
