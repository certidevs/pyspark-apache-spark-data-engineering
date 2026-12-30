#!/usr/bin/env bash
# Integración con scikit-learn, PyTorch y XGBoost: las órdenes de la lección, en orden.
# Antes, desde la carpeta del repositorio: uv run python preparar.py 09-ml/08-integraciones-ml
# Después, cópialas de una en una en una terminal abierta en brujula-spark.

# === Un modelo de scikit-learn puntúa dos millones de filas ===

uv run sklearn_udf.py 2>/dev/null

# === Un modelo por canal con applyInPandas ===

uv run por_categoria.py 2>/dev/null

# === XGBoost entrena dentro de Spark ===

uv run xgboost_spark.py 2>/dev/null
