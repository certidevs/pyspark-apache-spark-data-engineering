#!/usr/bin/env bash
# Calidad de datos: publicar o parar: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 11-produccion/02-calidad-datos
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Para empezar ===

uv sync

# === Medir mientras se escribe ===

uv run python calidad.py ayer

uv run python calidad.py buena
echo "exit=$?"

# === Tres reglas, tres decisiones ===

uv run python calidad.py mala
echo "exit=$?"

# === Quien lee conserva la versión de ayer ===

uv run python calidad.py leer

# === Comprobar después de publicar es demasiado tarde ===

uv run python calidad.py error
echo "exit=$?"

# === CHECK como última barrera ===

uv run python restriccion.py
echo "exit=$?"
