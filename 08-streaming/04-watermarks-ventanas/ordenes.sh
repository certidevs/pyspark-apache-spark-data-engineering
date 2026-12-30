#!/usr/bin/env bash
# Watermarks y ventanas temporales en Structured Streaming: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 08-streaming/04-watermarks-ventanas
# Después, cópialas de una en una en esa misma terminal.

# === Preparar la carpeta del proyecto ===

cd brujula-spark
uv sync

# === Ventas por hora con un watermark de una hora ===

rm -rf salida checkpoint
uv run python ventas_hora.py 1

# === Dieciséis horas: nada se descarta, pero hay que esperar ===

rm -rf salida checkpoint
uv run python ventas_hora.py 16

# === Ventanas deslizantes ===

rm -rf salida checkpoint
uv run python deslizante.py

# === Ventanas de sesión ===

rm -rf salida checkpoint
uv run python sesion.py

# === El fallo: el watermark después del groupBy ===

# La lección enseña este error a propósito
rm -rf checkpoint
uv run python watermark_al_final.py
