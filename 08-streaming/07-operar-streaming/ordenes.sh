#!/usr/bin/env bash
# Operar un flujo: reinicios, cambios y vigilancia: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 08-streaming/07-operar-streaming
# Después, cópialas de una en una en esa misma terminal.

# === Preparar la carpeta del proyecto ===

cd brujula-spark
uv sync

# === Vigilar el flujo ===

mkdir entrada
cp datos/flujo/pedidos/pedidos-0[1-3].jsonl entrada/
uv run python vigila.py & PID=$!

cp datos/flujo/pedidos/pedidos-0[4-6].jsonl entrada/

kill "$PID"
wait "$PID" 2>/dev/null || true

# === Matarlo a media escritura ===

uv run python vigila.py > /dev/null 2>&1 & PID=$!
cp datos/flujo/pedidos/pedidos-0[7-9].jsonl entrada/
while [ ! -f checkpoint/vigila/offsets/2 ]
do
  sleep 0.1
done
kill "$PID"
wait "$PID" 2>/dev/null || true
uv run python cuenta.py

uv run python vigila.py & PID=$!

kill "$PID"
wait "$PID" 2>/dev/null || true
uv run python cuenta.py

# === Qué admite el mismo checkpoint ===

rm -rf entrada checkpoint/por_canal
mkdir entrada
cp datos/flujo/pedidos/pedidos-0[1-3].jsonl entrada/
uv run python por_canal.py canal 4

cp datos/flujo/pedidos/pedidos-0[4-6].jsonl entrada/
uv run python por_canal.py canal 4 150

cp datos/flujo/pedidos/pedidos-0[7-8].jsonl entrada/
uv run python por_canal.py cliente_id 4 150 2> error.txt
echo "código de salida: $?"
grep -h -o "Existing key_schema.*" error.txt | head -n 1

uv run python por_canal.py canal 8 150
rm -rf checkpoint/por_canal
uv run python por_canal.py canal 8 150

# === Dos programas con el mismo checkpoint ===

rm -rf entrada tabla checkpoint/vigila
mkdir entrada
cp datos/flujo/pedidos/pedidos-0[1-3].jsonl entrada/
uv run python vigila.py > uno.log 2>&1 & PID1=$!
while [ ! -f checkpoint/vigila/commits/0 ]
do
  sleep 0.2
done
uv run python vigila.py > dos.log 2>&1 & PID2=$!
while ! grep -q "Flujo arrancado" dos.log
do
  sleep 0.2
done
cp datos/flujo/pedidos/pedidos-0[4-6].jsonl entrada/
while ! grep -q "ConcurrentModificationException" uno.log dos.log || \
  ! grep -q "Lote 1: 15 filas" uno.log dos.log
do
  sleep 0.2
done
if kill -0 "$PID1" 2>/dev/null; then kill "$PID1"; wait "$PID1" 2>/dev/null || true; fi
if kill -0 "$PID2" 2>/dev/null; then kill "$PID2"; wait "$PID2" 2>/dev/null || true; fi
grep -h -o "[a-zA-Z.]*ConcurrentModificationException" uno.log dos.log | head -n 1
grep -h "Lote 1" uno.log dos.log
