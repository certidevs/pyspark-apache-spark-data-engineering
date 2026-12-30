# Integración con scikit-learn, PyTorch y XGBoost

Cuándo entrena Spark y cuándo solo reparte. Un modelo de scikit-learn ya entrenado puntúa dos millones de filas con pandas_udf, un modelo por canal con applyInPandas y XGBoost sobre Spark con su early stopping. PyTorch solo reparte si el código usa torch.distributed.

Desde la carpeta del repositorio:

```bash
uv run python preparar.py 09-ml/08-integraciones-ml
cd brujula-spark
```

Después, copia las órdenes de [`ordenes.sh`](ordenes.sh) de una en una.

| Fichero | Apartado del curso |
| --- | --- |
| [`sklearn_udf.py`](sklearn_udf.py) | Un modelo de scikit-learn puntúa dos millones de filas |
| [`por_categoria.py`](por_categoria.py) | Un modelo por canal con applyInPandas |
| [`xgboost_spark.py`](xgboost_spark.py) | XGBoost entrena dentro de Spark |
