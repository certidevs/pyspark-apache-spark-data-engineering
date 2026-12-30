#!/usr/bin/env bash
# Joins entre flujos y eventos repetidos: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 08-streaming/06-joins-entre-flujos
# Después, cópialas de una en una en esa misma terminal.

# === Preparar la carpeta del proyecto ===

cd brujula-spark
uv sync

# === Avisos repetidos ===

rm -rf salida checkpoint
uv run python repetidos.py 4

rm -rf salida checkpoint
uv run python repetidos.py 1

# === Pedidos sin pago ===

rm -rf pendientes checkpoint
uv run python pagos_pendientes.py 1

uv run python martes.py
uv run python pagos_pendientes.py 1

# === Sin condición de tiempo ===

# La lección enseña este error a propósito
rm -rf salida checkpoint
uv run python sin_hora.py externo

rm -rf salida checkpoint
uv run python sin_hora.py interno
