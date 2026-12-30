#!/usr/bin/env bash
# Estado propio con transformWithState: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 08-streaming/08-estado-transformwithstate
# Después, cópialas de una en una en esa misma terminal.

# === Preparar la carpeta del proyecto ===

cd brujula-spark
uv sync

# === Probarlo sin flujo ===

uv run python prueba_procesador.py

# === El flujo ===

# La lección enseña este error a propósito
uv run python martes.py
uv run python avisos.py

# Antes, añade a avisos.py las líneas de RocksDB. avisos_con_almacen.py ya las trae
rm -rf salida checkpoint
uv run python avisos.py

# === Mirar lo guardado ===

uv run python estado.py 4

# === El fallo: olvidar borrar ===

# Antes, quita en procesador.py la línea self.pedido.clear() que dice la lección
rm -rf salida checkpoint
uv run python avisos.py
uv run python estado.py 10
