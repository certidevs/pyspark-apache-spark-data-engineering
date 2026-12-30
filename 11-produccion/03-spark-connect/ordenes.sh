#!/usr/bin/env bash
# Spark Connect: conexión remota cliente-servidor: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 11-produccion/03-spark-connect
# Después, cópialas de una en una en una terminal abierta en brujula-spark.
# Distinto de la lección: la última orden vuelve antes a brujula-spark

# === Dos proyectos, dos trabajos ===

uv sync

uv run python servidor.py

# === Un cliente sin Java ===

# En otra terminal, también desde brujula-spark. --no-workspace separa este proyecto del repositorio
mkdir -p ../connect-cliente
cd ../connect-cliente
uv init --bare --no-workspace --python 3.12
cp ../brujula-spark/cliente.py .
uv add pyspark-client "pandas>=2.2,<3"
cat > solo_cliente.csv <<'CSV'
id
1
CSV

uv run python cliente.py basico

# === RDD y contexto: dependen de la JVM ===

uv run python cliente.py rdd

# === Una columna mal escrita puede esperar ===

uv run python cliente.py columna

# === Una vista temporal reemplazada también cambia ===

uv run python cliente.py vista

# === El fichero se busca en el servidor ===

uv run python cliente.py fichero

# === Detener el servidor por su PID ===

# De vuelta en la terminal de brujula-spark
cd ../brujula-spark
uv run python parar.py
