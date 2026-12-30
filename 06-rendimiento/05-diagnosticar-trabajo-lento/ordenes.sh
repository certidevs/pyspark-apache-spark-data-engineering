#!/usr/bin/env bash
# Diagnosticar un trabajo lento: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 06-rendimiento/05-diagnosticar-trabajo-lento
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Deja el registro antes de lanzar ===

mkdir -p registros/eventos
uv run diagnosticar.py sesgo
uv run diagnosticar.py arreglado
uv run diagnosticar.py memoria
uv run diagnosticar.py troceado

# === Abre el History Server ===

export SPARK_HOME="$(uv run python -c "import pyspark; print(pyspark.__path__[0])")"
export SPARK_HISTORY_OPTS="-Dspark.history.fs.logDirectory=file://$PWD/registros/eventos"
$SPARK_HOME/sbin/start-history-server.sh

# === Las mismas cifras sin navegador ===

uv run diagnosticar_api.py

$SPARK_HOME/sbin/stop-history-server.sh
