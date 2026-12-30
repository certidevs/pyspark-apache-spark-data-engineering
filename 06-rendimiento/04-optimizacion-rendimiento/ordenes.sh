#!/usr/bin/env bash
# Optimización del rendimiento en PySpark: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 06-rendimiento/04-optimizacion-rendimiento
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Para empezar ===

uv run preparar_ventas.py

# === Lee el plan antes de tocar nada ===

uv run planes_informe.py

# === Mide un cambio cada vez ===

uv run medir.py

# === Cambiar el nivel de la caché no hace nada ===

uv run cache_nivel.py

# === Guardar en caché lo que se usa una vez ===

uv run cache_una_vez.py

# === AQE ya viene activo ===

uv run aqe_por_defecto.py
