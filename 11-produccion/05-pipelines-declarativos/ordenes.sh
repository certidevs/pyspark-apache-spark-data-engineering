#!/usr/bin/env bash
# Pipelines declarativos: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 11-produccion/05-pipelines-declarativos
# Después, cópialas de una en una en una terminal abierta en brujula-spark.
# Distinto de la lección: crear_pipelines.py hace los init, mkdir, cp y rm

# === Para empezar ===

uv sync
# Hace los dos `spark-pipelines init` de la lección y copia los datos de entrada
uv run python crear_pipelines.py

# === dry-run antes de escribir ===

cd brujula_pipeline
uv run spark-pipelines dry-run \
  --conf spark.ui.enabled=false --conf spark.log.level=ERROR

# La lección enseña este error a propósito: cambia antes "canal" por "canal_eq" en el groupBy
uv run spark-pipelines dry-run \
  --conf spark.ui.enabled=false --conf spark.log.level=ERROR

# === Ejecutar y comparar con el programa manual ===

uv run spark-pipelines run \
  --conf spark.ui.enabled=false --conf spark.log.level=ERROR

uv run python consultar.py
uv run python manual.py

# === Repetir sin perder los metadatos ===

rm -rf spark-warehouse pipeline-storage
uv run spark-pipelines run \
  --conf spark.sql.catalogImplementation=hive \
  --conf spark.ui.enabled=false --conf spark.log.level=ERROR

uv run spark-pipelines run --full-refresh ventas_mensuales \
  --conf spark.sql.catalogImplementation=hive \
  --conf spark.ui.enabled=false --conf spark.log.level=ERROR

# === Auto CDC y la alternativa MERGE ===

# La lección enseña este error a propósito
cd ../cdc_pipeline
uv run spark-pipelines run \
  --conf spark.ui.enabled=false --conf spark.log.level=ERROR

cd ..
uv run python merge.py
