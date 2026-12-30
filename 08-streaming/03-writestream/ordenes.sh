#!/usr/bin/env bash
# writeStream: escritura de streams y output modes: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 08-streaming/03-writestream
# Después, cópialas de una en una en esa misma terminal.

# === Preparar la carpeta del proyecto ===

cd brujula-spark
uv sync

# === Tres modos sobre el mismo recuento ===

rm -rf llegada checkpoint
mkdir -p llegada/pedidos
cp -p datos/flujo/pedidos/pedidos-0[123].jsonl llegada/pedidos/
uv run python modos.py complete

uv run python modos.py update

# La lección enseña este error a propósito
uv run python modos.py append

# === Escribir en una tabla Delta ===

rm -rf llegada checkpoint tablas
mkdir -p llegada/pedidos
cp -p datos/flujo/pedidos/*.jsonl llegada/pedidos/
uv run python tabla.py
uv run python tabla.py

rm -rf llegada checkpoint/tabla_con_nombre tablas/avisos_nombre
mkdir -p llegada/pedidos
cp -p datos/flujo/pedidos/*.jsonl llegada/pedidos/
uv run python tabla_con_nombre.py
uv run python tabla_con_nombre.py

# === Un lote por pedido: foreachBatch con MERGE ===

rm -rf llegada checkpoint tablas
mkdir -p llegada/pedidos
cp -p datos/flujo/pedidos/*.jsonl llegada/pedidos/
uv run python fusion.py
