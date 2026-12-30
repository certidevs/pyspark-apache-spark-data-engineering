#!/usr/bin/env bash
# Sistemas de recomendación con ALS: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 09-ml/07-sistemas-recomendacion
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Para empezar ===

curl -fL https://files.grouplens.org/datasets/movielens/ml-latest-small.zip -o movielens.zip
unzip -o movielens.zip ml-latest-small/ratings.csv
mkdir -p datos
mv ml-latest-small/ratings.csv datos/ratings.csv

# === Opiniones de Brújula: ALS pierde contra la media ===

uv run opiniones.py 2>/dev/null

# === El mismo ALS gana con datos densos: MovieLens ===

uv run movielens.py 2>/dev/null

# === Recomendar de verdad: top-3 y reserva de más vendidos ===

uv run recomendar.py 2>/dev/null

# === Datos implícitos: las compras como señal ===

uv run implicitos.py 2>/dev/null
