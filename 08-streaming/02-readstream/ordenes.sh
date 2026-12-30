#!/usr/bin/env bash
# readStream: lectura de streams en PySpark: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 08-streaming/02-readstream
# Después, cópialas de una en una. El flujo no se cierra solo: páralo con Ctrl+C antes de seguir en su terminal.
# Para repetir desde cero, borra la carpeta brujula-spark y prepárala otra vez.

# === Preparar la carpeta del proyecto ===

cd brujula-spark
uv sync

# === Sin esquema no hay flujo ===

# La lección enseña este error a propósito
rm -rf llegada checkpoint
mkdir -p llegada/pedidos
cp -p datos/flujo/pedidos/pedidos-01.jsonl llegada/pedidos/
uv run python sin_esquema.py

# === Un lote por fichero ===

rm -rf llegada checkpoint
mkdir -p llegada/pedidos
cp -p datos/flujo/pedidos/pedidos-01.jsonl llegada/pedidos/
cp -p datos/flujo/pedidos/pedidos-02.jsonl llegada/pedidos/
cp -p datos/flujo/pedidos/pedidos-03.jsonl llegada/pedidos/
uv run python por_fichero.py

# === Un fichero a medio copiar ===

# Antes, para el programa con Ctrl+C
rm -rf llegada checkpoint
mkdir -p llegada/pedidos
cp -p datos/flujo/pedidos/pedidos-01.jsonl llegada/pedidos/
uv run python por_fichero.py

# En otra terminal, dentro de brujula-spark, con el programa en marcha
head -n 3 datos/flujo/pedidos/pedidos-02.jsonl > llegada/pedidos/pedidos-02.jsonl

# También en la otra terminal, cuando salga el lote con tres avisos
tail -n 5 datos/flujo/pedidos/pedidos-02.jsonl >> llegada/pedidos/pedidos-02.jsonl

# También en la otra terminal
mkdir -p staging
cp datos/flujo/pedidos/pedidos-03.jsonl staging/
mv staging/pedidos-03.jsonl llegada/pedidos/

# === Tu turno ===

# Antes, para el programa, borra llegada y checkpoint, crea llegada/pedidos y cambia maxFilesPerTrigger a 2 en por_fichero.py
cp -p datos/flujo/pedidos/pedidos-01.jsonl llegada/pedidos/
cp -p datos/flujo/pedidos/pedidos-02.jsonl llegada/pedidos/
cp -p datos/flujo/pedidos/pedidos-03.jsonl llegada/pedidos/
cp -p datos/flujo/pedidos/pedidos-04.jsonl llegada/pedidos/
cp -p datos/flujo/pedidos/pedidos-05.jsonl llegada/pedidos/
cp -p datos/flujo/pedidos/pedidos-06.jsonl llegada/pedidos/
cp -p datos/flujo/pedidos/pedidos-07.jsonl llegada/pedidos/
cp -p datos/flujo/pedidos/pedidos-08.jsonl llegada/pedidos/
cp -p datos/flujo/pedidos/pedidos-09.jsonl llegada/pedidos/
