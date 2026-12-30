#!/usr/bin/env bash
# spark-submit y despliegue en producción: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 11-produccion/04-spark-submit-despliegue
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Anatomía de spark-submit ===

uv sync

uv run spark-submit \
  --master "local[2]" \
  --conf spark.ui.enabled=false \
  --conf spark.log.level=ERROR \
  carga.py

uv run spark-submit \
  --master "local[2]" \
  --conf spark.ui.enabled=false \
  --conf spark.log.level=ERROR \
  carga.py \
  --canal Web

# === El código de salida es parte del contrato ===

uv run spark-submit \
  --master "local[2]" \
  --conf spark.ui.enabled=false \
  --conf spark.log.level=ERROR \
  errores.py \
  tragar
echo "exit=$?"

uv run spark-submit \
  --master "local[2]" \
  --conf spark.ui.enabled=false \
  --conf spark.log.level=ERROR \
  errores.py \
  propagar
echo "exit=$?"

# === La configuración tiene prioridad ===

uv run spark-submit \
  --master "local[2]" \
  --conf spark.ui.enabled=false \
  --conf spark.sql.session.timeZone=UTC \
  --conf spark.log.level=ERROR \
  configuracion.py

# === Operador de Kubernetes: leer, no desplegar ===

uv run python revisar_operador.py
