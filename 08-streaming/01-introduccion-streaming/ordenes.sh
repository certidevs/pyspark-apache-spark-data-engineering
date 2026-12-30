#!/usr/bin/env bash
# Introducción a Structured Streaming: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 08-streaming/01-introduccion-streaming
# Después, cópialas de una en una. El flujo no se cierra solo: páralo con Ctrl+C antes de seguir en su terminal.
# Para repetir desde cero, borra la carpeta brujula-spark y prepárala otra vez.

# === Preparar la carpeta del proyecto ===

cd brujula-spark
uv sync

# En Ubuntu y WSL 2: export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
export JAVA_HOME="$(/usr/libexec/java_home -v 21)"

# === Contar avisos mientras llegan ===

mkdir -p llegada/pedidos
cp -p datos/flujo/pedidos/pedidos-01.jsonl llegada/pedidos/
uv run python avisos_flujo.py

# En otra terminal, dentro de brujula-spark, con el programa en marcha
cp -p datos/flujo/pedidos/pedidos-02.jsonl llegada/pedidos/

# === Reanudar con el mismo checkpoint ===

# Antes, para el programa con Ctrl+C en su terminal
cp -p datos/flujo/pedidos/pedidos-03.jsonl llegada/pedidos/
uv run python avisos_flujo.py
