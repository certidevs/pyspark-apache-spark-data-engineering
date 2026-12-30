#!/usr/bin/env bash
# PySpark Structured Streaming con Apache Kafka: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 08-streaming/05-streaming-kafka
# Después, cópialas de una en una en esa misma terminal.

# === Enviar los pedidos al topic ===

cd brujula-spark
uv sync
docker compose up -d --wait

uv run python enviar.py datos/flujo/pedidos/*.jsonl

# === Leer el topic: el valor llega en binario ===

uv run python leer_kafka.py

# === De Kafka a Delta sin perder ni repetir ===

uv run python kafka_a_delta.py

# === Cuando el checkpoint manda sobre startingOffsets ===

uv run python kafka_a_delta.py

# === Un mensaje roto, apartado ===

printf '%s\n' '{"evento_id": "ped-99999", "pedido_id": 99999, "canal": "Web"' > roto.jsonl
uv run python enviar.py roto.jsonl
uv run python kafka_a_delta.py
cat rechazados/*.txt
